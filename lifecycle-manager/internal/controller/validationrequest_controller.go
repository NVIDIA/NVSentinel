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
	"log/slog"
	"time"

	"cel.dev/cel-go/cel"
	corev1 "k8s.io/api/core/v1"
	resourcev1 "k8s.io/api/resource/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	annotationutil "github.com/nvidia/nvsentinel/commons/pkg/annotation"
	"github.com/nvidia/nvsentinel/lifecycle-manager/api/v1alpha1"
	"github.com/nvidia/nvsentinel/lifecycle-manager/pkg/config"
	"github.com/nvidia/nvsentinel/lifecycle-manager/pkg/metrics"
)

const (
	annotationActiveValidationRequest = "nvsentinel.nvidia.com/active-validation-request"
	finalizerName                     = "nvsentinel.nvidia.com/validation-request"
	// ValidationRequests are cluster scoped. Use a distinct queue key for
	// label cleanup that must survive deletion of the successful request.
	labelCleanupNamespace = "validation-label-cleanup"
	// Provider watches usually wake the request sooner.
	providerCleanupRequeue = 30 * time.Second
)

type ValidationRequestReconciler struct {
	client.Client
	APIReader         client.Reader
	Scheme            *runtime.Scheme
	Config            *config.Config
	Namespace         string
	ReadinessPrograms map[string]cel.Program
	// ResourceSliceWatch is derived from the readiness criteria: whether they read resourceSlices and which drivers.
	ResourceSliceWatch resourceSliceWatch
	// Only the manager cache supports the confirmed request index.
	handoffCache client.Reader
}

func NewValidationRequestReconciler(cl client.Client, apiReader client.Reader, scheme *runtime.Scheme,
	cfg *config.Config, namespace string) (*ValidationRequestReconciler, error) {
	r := &ValidationRequestReconciler{
		Client:    cl,
		APIReader: apiReader,
		Scheme:    scheme,
		Config:    cfg,
		Namespace: namespace,
	}

	if cfg != nil && cfg.Validation != nil {
		programs, watch, err := buildReadinessPrograms(cfg.Validation.Spec.ReadinessCriteria)
		if err != nil {
			return nil, fmt.Errorf("build readiness criteria programs: %w", err)
		}

		r.ReadinessPrograms = programs
		r.ResourceSliceWatch = watch
	}

	return r, nil
}

func (r *ValidationRequestReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if err := mgr.GetFieldIndexer().IndexField(context.Background(), &corev1.Node{},
		confirmedRequestField, confirmedRequests); err != nil {
		return fmt.Errorf("index confirmed handoffs: %w", err)
	}

	r.handoffCache = mgr.GetCache()

	controllerManager := ctrl.NewControllerManagedBy(mgr).
		For(&v1alpha1.ValidationRequest{}).
		Watches(&corev1.Node{}, handler.EnqueueRequestsFromMapFunc(r.nodeToValidationRequest),
			builder.WithPredicates(predicate.NewPredicateFuncs(func(obj client.Object) bool {
				_, ok := obj.GetAnnotations()[annotationutil.ValidationSessionKey]

				return ok || obj.GetAnnotations()[annotationutil.HandoffKey] != "" ||
					obj.GetAnnotations()[annotationutil.ValidationLabelsKey] != ""
			}))).
		Named("validationrequest")

	// A DRA driver can publish a ResourceSlice after the last node update, so readiness criteria that read
	// resourceSlices need slice events to unblock pending requests.
	if r.ResourceSliceWatch.Enabled {
		controllerManager = controllerManager.Watches(&resourcev1.ResourceSlice{},
			handler.EnqueueRequestsFromMapFunc(r.resourceSliceToValidationRequest),
			builder.WithPredicates(resourceSliceDriverPredicate(r.ResourceSliceWatch.Drivers)))
	}

	// We need to reference the dynamic types from the TestProviders in the ValidationConfiguration. Normally, you can
	// specify a static type in Owns like this: Owns(&batchv1.Job{})
	for _, provider := range r.Config.Validation.Spec.Providers {
		u := &unstructured.Unstructured{}
		u.SetGroupVersionKind(schema.GroupVersionKind{
			Group:   provider.APIGroup,
			Version: provider.Version,
			Kind:    provider.Kind,
		})
		// Namespaced-scoped TestProvider resources will only be monitored in the same namespace which is running
		// the lifecycle-manager pod from the Cache setting based to NewManager.
		controllerManager = controllerManager.Owns(u)
	}

	return controllerManager.Complete(r)
}

func (r *ValidationRequestReconciler) nodeToValidationRequest(ctx context.Context,
	obj client.Object) []reconcile.Request {
	entries, err := annotationutil.ParseValidationSession(obj.GetAnnotations()[annotationutil.ValidationSessionKey])
	if err != nil {
		logf.FromContext(ctx).Error(err, "Failed to parse validation-session annotation", "node", obj.GetName())
		return nil
	}

	var requests []reconcile.Request
	for _, e := range entries {
		requests = append(requests, reconcile.Request{NamespacedName: types.NamespacedName{Name: e.Name}})
	}

	for _, name := range confirmedRequests(obj) {
		requests = append(requests, reconcile.Request{NamespacedName: types.NamespacedName{Name: name}})
	}

	if len(requests) == 0 && obj.GetAnnotations()[quarantineRecord] == "" {
		snapshot, err := annotationutil.ReadLabelSnapshot(obj.GetAnnotations())
		if err == nil && snapshot.CleanupPending {
			requests = append(requests, reconcile.Request{NamespacedName: types.NamespacedName{
				Namespace: labelCleanupNamespace, Name: obj.GetName(),
			}})
		}
	}

	return requests
}

func (r *ValidationRequestReconciler) resourceSliceToValidationRequest(ctx context.Context,
	obj client.Object) []reconcile.Request {
	nodeName := resourceSliceNodeName(obj)
	if len(nodeName) == 0 {
		return nil
	}

	var node corev1.Node
	if err := r.Get(ctx, client.ObjectKey{Name: nodeName}, &node); err != nil {
		if !apierrors.IsNotFound(err) {
			logf.FromContext(ctx).Error(err, "Failed to get node for ResourceSlice", "node", nodeName,
				"resourceSlice", obj.GetName())
		}

		return nil
	}

	return r.nodeToValidationRequest(ctx, &node)
}

/*
Outside of controller start-up or a SyncPeriod, we expect the Reconcile function to be triggered by edge-based signals
for ValidationRequest, nodes, or test provider resources. This is configured above in SetupWithManager:
- ValidationRequest CREATE, UPDATE, and DELETE events will fire the reconciler.
- Node CREATE, UPDATE, and DELETE events where the node has the validation-session annotation will fire the reconciler
for each ValidationRequest listed in the session annotation. In practice, CREATE events will never fire due to the
annotation not existing. DELETE events still fire, since the last-known cached object retains the annotation, and
this is the only signal that drives reconciling a ValidationRequest after one of its nodes is deleted.
- TestProvider resource CREATE, UPDATE, and DELETE events which have an OwnerReference for a ValidationRequest.
- ResourceSlice CREATE, UPDATE, and DELETE events, only if a readinessCriteria expression references
resourceSlices. These fire the reconciler for each ValidationRequest in the session annotation of the slice's node.

We also requeue for provider timeouts and as a fallback while cancellation waits for foreground deletion.

ValidationRequest phase transitions:
1. Init -> Pending -> Succeeded/Failed
2. Init -> Pending -> Running -> Succeeded/Failed

TestGroup transitions within a ValidationRequest:
1. Without any retries: Pending -> Running -> Succeeded/Failed
2. With 1 retry: Pending -> Running -> Pending -> Running -> Succeeded/Failed
3. Built directly as Failed with no attempts, if it cannot meet its batch minimum when initial TestGroups are built.
4. Pending -> Failed/Succeeded with no attempts, if a deleted node drops it below its batch minimum before it starts.

There is no overall timeout applied to a ValidationRequest. Our 2 initial clients (node-validation-controller and
fault-quarantine) do not poll for the ValidationRequest status to enter a terminal state. A node will remain cordoned
whether the ValidationRequest entered a terminal status or is blocked (on either a NodeReadinessViolation or
stuck TestProvider resource deletion). In the future, we could add an optional timeout to requests if there are clients
watching for ValidationRequests entering a terminal status.

Nodes targeted by a ValidationRequest will have the following 2 annotations:
- active-validation-request: indicates if the node has a running ValidationRequest. This is used to ensure each node
only has 1 running request at a time.
- validation-session: tracks all ValidationRequests targeting the node which are pending, running, or failed
(successful requests are removed from the session). This is used for managing the validation scheduling gate. See
reconcilePending for more details.

The state of these 2 annotations is converted into a validation-state label:
- [no label]: validation-session has no entries for the node.
- validation-pending: validation-session has at least 1 entry, active-validation-request is not set, and at least 1
entry is not yet failed.
- validating: active-validation-request is set. Its corresponding validation-session entry is never failed, but the
node's session may also hold other, unrelated entries in any state.
- validation-failed: validation-session has at least 1 entry, active-validation-request is not set, and every entry
is marked failed.
*/
func (r *ValidationRequestReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	if req.Namespace == labelCleanupNamespace {
		return ctrl.Result{}, r.retryLabelCleanup(ctx, req.Name)
	}

	return r.reconcileRequest(ctx, req)
}

func (r *ValidationRequestReconciler) reconcileRequest(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var validationRequest v1alpha1.ValidationRequest
	if err := r.Get(ctx, req.NamespacedName, &validationRequest); err != nil {
		return ctrl.Result{}, r.handleRequestReadError(ctx, req.Name, err)
	}

	if !validationRequest.DeletionTimestamp.IsZero() {
		return r.reconcileDelete(ctx, &validationRequest)
	}

	if validationRequest.Status.Phase == "" {
		return r.reconcileInit(ctx, &validationRequest)
	}

	wait, err := r.acceptHandoff(ctx, &validationRequest)
	if err != nil {
		return ctrl.Result{}, err
	}

	// Compare providers against the registered tests, not a new set of defaults.
	if _, err := r.originalProviders(&validationRequest); err != nil {
		return ctrl.Result{}, err
	}

	switch validationRequest.Status.Phase {
	case v1alpha1.PhasePending:
		if wait {
			return ctrl.Result{}, nil
		}

		return r.reconcilePending(ctx, &validationRequest)
	case v1alpha1.PhaseRunning:
		return r.reconcileRunning(ctx, &validationRequest, wait)
	case v1alpha1.PhaseSucceeded, v1alpha1.PhaseFailed:
		return ctrl.Result{}, r.reconcileTerminal(ctx, &validationRequest)
	}

	return ctrl.Result{}, nil
}

func (r *ValidationRequestReconciler) reconcileTerminal(ctx context.Context, vr *v1alpha1.ValidationRequest) error {
	var releaseErr error
	if vr.Status.Phase == v1alpha1.PhaseSucceeded {
		releaseErr = r.retryDeferredRelease(ctx, vr)
	}

	_, cleanupErr := r.cleanupFinishedTestGroupObjects(ctx, vr)

	return errors.Join(releaseErr, cleanupErr)
}

func (r *ValidationRequestReconciler) reconcileInit(ctx context.Context,
	validationRequest *v1alpha1.ValidationRequest) (ctrl.Result, error) {
	// Provider bindings come from the controller, never from a newly submitted request.
	_, supplied := validationRequest.Annotations[v1alpha1.ValidationProvidersAnnotation]
	delete(validationRequest.Annotations, v1alpha1.ValidationProvidersAnnotation)

	if controllerutil.AddFinalizer(validationRequest, finalizerName) || supplied {
		if err := r.Update(ctx, validationRequest); err != nil {
			return ctrl.Result{}, fmt.Errorf("add finalizer to ValidationRequest %q: %w", validationRequest.Name, err)
		}
	}

	now := metav1.Now()
	validationRequest.Status.Phase = v1alpha1.PhasePending
	validationRequest.Status.StartTime = &now

	if err := r.Status().Update(ctx, validationRequest); err != nil {
		return ctrl.Result{}, fmt.Errorf("update ValidationRequest %q status to pending: %w",
			validationRequest.Name, err)
	}

	slog.InfoContext(ctx, "ValidationRequest started", "validationRequest", validationRequest.Name,
		"nodes", nodeSpecNames(validationRequest.Spec.Nodes),
		"tests", resolveValidationRequestTests(validationRequest, r.Config))

	metrics.ValidationRequestsTotal.Inc()

	return ctrl.Result{}, nil
}

/*
What causes a pending ValidationRequest to be blocked?
- A node referenced in the request has a NodeReadinessViolation
- A node referenced in the request already has a running request

What causes a pending ValidationRequest to transition to a terminal status (and never enter running)?
- If a given test has a BatchMinimumNotMet failure and the BatchFailurePolicy is fail, the request will be failed.
- If a given test has a BatchMinimumNotMet failure and the BatchFailurePolicy is ignore, the given test will be skipped.
- If all nodes are deleted, the entire request will be marked as successful (regardless of the BatchFailurePolicy).
- If all tests are skipped, the entire request will be marked as successful.

What happens if a node referenced in a pending ValidationRequest is deleted?
- The node will be skipped and removed from consideration. If this results in a BatchMinimumNotMet error,
refer to the section above.

How are we ensuring that nodes only have 1 running ValidationRequest?
- If a given node requires multiple tests that cannot be batched, reconcileRunning below ensures that a given node
does not have multiple running TestGroups.
- It is the responsibility of reconcilePending to ensure that multiple ValidationRequest CRs targeting the same node
are all added to the validation-session for a given node. However, only 1 of those requests may be running at a given
time.
- Since MaxConcurrentReconciles is 1 in this controller, we can directly check if the active-validation-request
annotation is present in a given node prior to marking the request as running. If the controller supported multiple
threads, we would need to implement node-level locking within the controller by using the K8s API. This could be
accomplished by using a get and update/patch that is conditional on the latest observed ResourceVersion to check for a
conflicting update.
- For tracking if a given node has an active ValidationRequest, we are leveraging the active-validation-request
annotation. An alternative would be for the controller to list all running requests and check for node overlap prior
to starting a new request.

How are validation-sessions managed across ValidationRequests?
- A given request is added to a node's validation-session annotation when it is pending.
- A given request is removed from a node's validation-session once the same request transitions to successful, if the
same request is deleted, or if the request transitioned to failed but an equivalent request transitions to successful.
We consider a request equivalent if it covers the same set of tests for the given node. Note that an equivalent request
is only permitted to remove failed requests from the validation-session, and it is not permitted to skip any pending or
running requests.
- A validation-session annotation is removed as soon as all requests are removed. At this point, any cordon or taint
specified in the validation request is also removed from the node.
*/
func (r *ValidationRequestReconciler) reconcilePending(ctx context.Context,
	validationRequest *v1alpha1.ValidationRequest) (ctrl.Result, error) {
	criteria := r.Config.Validation.Spec.ReadinessCriteria
	resolvedTests := resolveValidationRequestTests(validationRequest, r.Config)

	existingNodes, deletedNodes, allReady, err := r.classifyPendingNodes(ctx, validationRequest, criteria, resolvedTests)
	if err != nil {
		return ctrl.Result{}, err
	}

	if !allReady {
		return ctrl.Result{}, nil
	}

	// If every node has been deleted, mark the request as successful
	if len(existingNodes) == 0 {
		return r.completeValidationRequest(ctx, validationRequest, v1alpha1.PhaseSucceeded, deletedNodes, nil)
	}

	testGroups, failedGroupsPresent, skippedTests := buildInitialTestGroups(validationRequest, r.Config, existingNodes)

	if len(skippedTests) > 0 {
		slog.InfoContext(ctx, "Skipping tests: batch minimum not met and BatchFailurePolicy is ignore",
			"validationRequest", validationRequest.Name, "tests", skippedTests)
	}

	// If all tests are skipped from BatchMinimumNotMet failures but all tests specify a BatchFailurePolicy of ignore,
	// mark the request as successful
	if len(testGroups) == 0 {
		return r.completeValidationRequest(ctx, validationRequest, v1alpha1.PhaseSucceeded, deletedNodes, skippedTests)
	}

	validationRequest.Status.TestGroups = testGroups

	// If there's at least 1 test with a BatchMinimumNotMet failure that specifies a BatchFailurePolicy of fail,
	// mark the request as failed
	if failedGroupsPresent {
		return r.completeValidationRequest(ctx, validationRequest, v1alpha1.PhaseFailed, deletedNodes, skippedTests)
	}

	// If we have at least 1 existing node and there's at least 1 test which has not been skipped, mark the
	// request as running and start the eligible TestGroups.
	return r.transitionValidationRequestToRunning(ctx, validationRequest, existingNodes, deletedNodes, skippedTests)
}

func (r *ValidationRequestReconciler) classifyPendingNodes(ctx context.Context,
	validationRequest *v1alpha1.ValidationRequest, criteria []v1alpha1.CriteriaSpec, resolvedTests []string) (
	existingNodes map[string]bool, deletedNodes []string, allReady bool, err error) {
	existingNodes = make(map[string]bool, len(validationRequest.Spec.Nodes))
	allReady = true

	for _, ns := range validationRequest.Spec.Nodes {
		exists, ready, err := r.addToSessionAndCheckEligibility(ctx, ns, validationRequest, criteria, resolvedTests)
		if err != nil {
			return nil, nil, false, err
		}

		switch {
		case !exists:
			// Deleted nodes will be marked as skipped
			deletedNodes = append(deletedNodes, ns.Name)
		case !ready:
			// Any node with a NodeReadinessViolation will keep the request in Pending. We don't return early here so
			// that every remaining node still gets added to the validation-session annotation
			allReady = false
		default:
			existingNodes[ns.Name] = true
		}
	}

	return existingNodes, deletedNodes, allReady, nil
}

/*
A given ValidationRequest will be marked as Succeeded if all TestGroups are marked as Succeeded, or if any Failed
TestGroups only cover nodes that have all been skipped (see terminalPhase and allNodesSkipped below).
- TestGroups can run concurrently if they have no overlapping nodes and do not exceed the maxConcurrentGroups limit
- A failed TestGroup will block any pending TestGroup from starting. Any existing running TestGroup will be allowed to
complete. A TestGroup will only be marked as failed after all retries are exhausted for retryable failures. See the
section below for what causes TestGroup failures and which are retryable.
- After the ValidationRequest reaches a terminal status and transitions out of running, the active-validation-request
annotation will be removed from each node in the request.
- If the request succeeded, the request will be removed from the validation-session for each node, and it will be
permitted to clear any equivalent failed requests. If the request failed, it will persist in the validation-session and
removing it will require either the request being deleted or an equivalent request succeeding.

What causes a running ValidationRequest to fail?
- If any individual TestGroup is marked as Failed.
- Any TestGroup failure that can be retried will cause the TestGroup to transition from Running -> Pending.
- If the failure is not retryable or if all retries have been exhausted, we will transition from Running -> Failed.
- Completed attempts have their test provider resources deleted only after the ValidationRequest status, including
the new TestGroup phase, has been persisted. Cleanup failures are retried on the next reconcile, including when the
ValidationRequest has already reached a terminal phase.
- Retryable failures: TestFailed, TestTimeout, NodeReadinessViolation, NodeDeleted
- BatchMinimumNotMet is never a Running TestGroup's failure reason. It can only occur while a ValidationRequest is
pending, during buildInitialTestGroups. Once running, a deleted node that drops a TestGroup below its batch minimum
still records NodeDeleted as the attempt's failure reason, even though the resulting TestGroup phase may be Failed. In
this sense, BatchMinimumNotMet is a non-retryable failure.
- In the case of a NodeReadinessViolation, we will fail the current attempt before waiting to retry until the node
passes the criteria.

What causes a running ValidationRequest to be blocked (meaning that a TestGroup is stuck pending)?
- A node referenced in the TestGroup has a NodeReadinessViolation.
- A node referenced in the TestGroup overlaps with a running TestGroup. This period is bounded by the TestProvider
timeoutSeconds which ensures groups make progress.
- The MaxConcurrentGroups limit, which specifies the maximum number of running TestGroups, has been reached.
- A previous TestGroup attempt has a resource stuck deleting. This could be caused by foregroundDeletion waiting on
child resources to be deleted, custom finalizers, or a delay in pod deletion.
- A node referenced in the TestGroup overlaps with a different pending TestGroup that is blocked for the reason above
(its previous attempt's resource is stuck deleting). In other words, the pending TestGroup with the stuck deleting
resource will block other TestGroups which reference a subset of the same nodes (so it behaves as if its status
was running).
- Note that we check if nodes are deleted or not ready prior to starting new TestGroups so it's possible that a pending
TestGroup is marked as Failed without ever starting an attempt, if removing its deleted nodes drops it below the
minimum required for a test with a BatchFailurePolicy of fail. No attempt is created in this case, so no failure
reason (NodeDeleted or otherwise) is recorded, only the TestGroup phase is set to Failed.

What happens if a node referenced in a running ValidationRequest is deleted?
- Any Running TestGroup will have its attempt marked as Failed due to a NodeDeleted error.
- The node will be moved to the skipped section on the ValidationRequest and we will always re-evaluate the node
minimums for each of its tests.
- If the node minimums are still met for the given tests, the TestGroup will be permitted to be retried, provided
retries have not been exhausted (since NodeDeleted is a retryable failure).
- If the node minimums are no longer met for a given test and the BatchFailurePolicy is fail, the TestGroup will be
marked as Failed (with a failure reason of NodeDeleted) which will result in the overall request failing.
- If the node minimums are no longer met for a given test and the BatchFailurePolicy is ignore, the given test will be
skipped. If this TestGroup has other batched tests, the remaining tests will be retried. If all tests are skipped, the
TestGroup will be marked as Successful.
- If all tests are skipped, each individual TestGroup will always be marked as successful. However, it's possible that
all nodes were deleted and all TestGroups failed with a NodeDeleted failure reason because a test had a
BatchFailurePolicy of fail. As a result, we do a final check if all nodes were deleted prior to marking an overall
ValidationRequest as failed or successful.
*/
func (r *ValidationRequestReconciler) reconcileRunning(ctx context.Context,
	validationRequest *v1alpha1.ValidationRequest, waitingForHandoff bool) (ctrl.Result, error) {
	hasFailedTestGroups, hasRunningTestGroups, hasPendingTestGroups, err := r.reconcileTestGroups(ctx, validationRequest)
	if err != nil {
		r.cleanupAfterReconcileFailure(ctx, validationRequest.Name)

		return ctrl.Result{}, err
	}

	// During upgrades a previous controller may already have started an attempt.
	// Process its result and timeout, but do not start new work before confirmation.
	if !hasFailedTestGroups && !waitingForHandoff {
		if err := r.startPendingTestGroups(ctx, validationRequest); err != nil {
			// Finished attempts must still be persisted and cleaned up, since their provider objects may be the
			// reason a new one cannot be created (for example an object count quota).
			_, cleanupErr := r.persistAndCleanup(ctx, validationRequest, "after start failure")

			return ctrl.Result{}, errors.Join(err, cleanupErr)
		}
	}

	// A ValidationRequest is considered terminal if it has no running TestGroups and if it has either:
	// 1. It has no pending TestGroups
	// 2. It has pending TestGroups but there's at least 1 failed TestGroup
	// Note that if we discover a failed TestGroup, we'll allow any running test group to complete before marking the
	// ValidationRequest with a terminal status.
	allTerminal := !hasRunningTestGroups && (!hasPendingTestGroups || hasFailedTestGroups)

	// Persist attempt results before deleting the provider objects. An interrupted provider can
	// still be running after DELETE, so do not release its nodes until it disappears.
	pending, err := r.persistAndCleanup(ctx, validationRequest, "while running")
	if err != nil {
		return ctrl.Result{}, err
	}

	if allTerminal && !pending {
		phase := terminalPhase(hasFailedTestGroups, validationRequest)

		return r.completeValidationRequest(ctx, validationRequest, phase, nil, nil)
	}

	return ctrl.Result{RequeueAfter: r.nextRequeueAfter(validationRequest, pending)}, nil
}

// cleanupAfterReconcileFailure cleans up attempts that an earlier reconcile already persisted, so that a failure while
// reconciling one running TestGroup does not block cleanup for the other TestGroups. Errors are only logged because the
// caller returns the reconcile error.
func (r *ValidationRequestReconciler) cleanupAfterReconcileFailure(ctx context.Context, validationRequestName string) {
	if err := r.cleanupPersistedTestGroupObjects(ctx, validationRequestName); err != nil {
		slog.WarnContext(ctx, "Failed to clean up finished TestGroup objects", "validationRequest",
			validationRequestName, "error", err)
	}
}

// persistAndCleanup persists the attempt results before deleting the provider objects of finished attempts. Nothing is
// deleted if the status update fails.
func (r *ValidationRequestReconciler) persistAndCleanup(ctx context.Context,
	validationRequest *v1alpha1.ValidationRequest, stage string) (bool, error) {
	if err := r.Status().Update(ctx, validationRequest); err != nil {
		return false, fmt.Errorf("update ValidationRequest %q status %s: %w", validationRequest.Name, stage, err)
	}

	return r.cleanupFinishedTestGroupObjects(ctx, validationRequest)
}

// A foreground DELETE can succeed while the provider still runs. Keep the request finalizer
// and any remaining node claims and scheduling gates until provider cleanup finishes (ADR-049).
func (r *ValidationRequestReconciler) reconcileDelete(ctx context.Context,
	validationRequest *v1alpha1.ValidationRequest) (ctrl.Result, error) {
	if !controllerutil.ContainsFinalizer(validationRequest, finalizerName) {
		return ctrl.Result{}, nil
	}

	pending, err := r.cancelProviders(ctx, validationRequest)
	if err != nil {
		return ctrl.Result{}, err
	}

	// A timeout can leave a failed request in the validation session while its Job terminates.
	// Only successful requests have already released their nodes.
	if pending && validationRequest.Status.Phase != v1alpha1.PhaseSucceeded {
		return ctrl.Result{RequeueAfter: providerCleanupRequeue}, nil
	}

	if err := r.releaseNodesFromDeletedRequest(ctx, validationRequest); err != nil {
		return ctrl.Result{}, err
	}

	controllerutil.RemoveFinalizer(validationRequest, finalizerName)

	if err := r.Update(ctx, validationRequest); err != nil {
		return ctrl.Result{}, fmt.Errorf("remove finalizer from ValidationRequest %q: %w", validationRequest.Name, err)
	}

	return ctrl.Result{}, nil
}

func (r *ValidationRequestReconciler) completeValidationRequest(ctx context.Context,
	validationRequest *v1alpha1.ValidationRequest, phase v1alpha1.Phase,
	skippedNodes, skippedTests []string) (ctrl.Result, error) {
	// A first CREATE can outlive its status write. A Pending retry with no remaining work
	// must clean up those objects before losing the Pending cancellation path.
	if _, recorded := validationRequest.Annotations[v1alpha1.ValidationProvidersAnnotation]; recorded &&
		validationRequest.Status.Phase == v1alpha1.PhasePending {
		if err := r.checkValidationRequestIsCurrent(ctx, validationRequest); err != nil {
			return ctrl.Result{}, err
		}

		pending, err := r.cancelProviders(ctx, validationRequest)
		if err != nil {
			return ctrl.Result{}, err
		}

		if pending {
			return ctrl.Result{RequeueAfter: providerCleanupRequeue}, nil
		}
	}

	phase, err := r.releaseNodesOnCompletion(ctx, validationRequest, phase)
	if err != nil {
		return ctrl.Result{}, err
	}

	validationRequest.Status.Skipped = buildSkippedStatus(validationRequest.Status.Skipped, skippedNodes, skippedTests)

	now := metav1.Now()
	validationRequest.Status.Phase = phase
	validationRequest.Status.CompletionTime = &now

	if err := r.Status().Update(ctx, validationRequest); err != nil {
		return ctrl.Result{}, fmt.Errorf("update ValidationRequest %q status to %s: %w",
			validationRequest.Name, phase, err)
	}

	var skippedNodeNames, skippedTestNames []string
	if validationRequest.Status.Skipped != nil {
		skippedNodeNames = validationRequest.Status.Skipped.Nodes
		skippedTestNames = validationRequest.Status.Skipped.Tests
	}

	slog.InfoContext(ctx, "ValidationRequest completed", "validationRequest", validationRequest.Name,
		"phase", phase, "skippedNodes", skippedNodeNames, "skippedTests", skippedTestNames)

	metricStatus := metrics.StatusFailure
	if phase == v1alpha1.PhaseSucceeded {
		metricStatus = metrics.StatusSuccess
	}

	metrics.ValidationRequestsCompletedTotal.WithLabelValues(metricStatus).Inc()

	duration := now.Sub(validationRequest.Status.StartTime.Time)
	metrics.ValidationRequestsDurationSeconds.WithLabelValues(metricStatus).Observe(duration.Seconds())

	_, err = r.cleanupFinishedTestGroupObjects(ctx, validationRequest)

	return ctrl.Result{}, err
}

/*
releaseNodesOnCompletion releases the nodes of a successful request, or marks the session entry of every node of a
failed request as failed. The nodes of a successful request are released only when every one of them still satisfies
the readiness criteria. Otherwise the request completes as Failed with a ReleaseBlocked condition, and its nodes keep
their failed session entry and their scheduling gate until an equivalent request succeeds or the request is deleted.
*/
func (r *ValidationRequestReconciler) releaseNodesOnCompletion(ctx context.Context,
	validationRequest *v1alpha1.ValidationRequest, phase v1alpha1.Phase) (v1alpha1.Phase, error) {
	if phase == v1alpha1.PhaseSucceeded {
		violations, err := r.releaseNodesFromSuccessfulRequest(ctx, validationRequest,
			resolveValidationRequestTests(validationRequest, r.Config))
		if err != nil {
			return phase, err
		}

		if len(violations) == 0 {
			return phase, nil
		}

		slog.WarnContext(ctx, "Node failed readiness criteria before validation release; failing the request",
			"validationRequest", validationRequest.Name, "violations", violations.message())
		setReleaseBlockedCondition(validationRequest, violations)

		phase = v1alpha1.PhaseFailed
	}

	return phase, r.releaseNodesFromFailedRequest(ctx, validationRequest)
}

func setReleaseBlockedCondition(validationRequest *v1alpha1.ValidationRequest, violations readinessViolations) {
	meta.SetStatusCondition(&validationRequest.Status.Conditions, metav1.Condition{
		Type:               conditionTypeReleaseBlocked,
		Status:             metav1.ConditionTrue,
		ObservedGeneration: validationRequest.Generation,
		Reason:             string(v1alpha1.FailureReasonNodeReadinessViolation),
		Message:            violations.message(),
	})
}

func (r *ValidationRequestReconciler) transitionValidationRequestToRunning(ctx context.Context,
	validationRequest *v1alpha1.ValidationRequest, existingNodes map[string]bool, deletedNodes []string,
	skippedTests []string) (ctrl.Result, error) {
	if err := r.saveProviders(ctx, validationRequest); err != nil {
		return ctrl.Result{}, err
	}

	for n := range existingNodes {
		if err := r.setActiveValidationRequest(ctx, n, validationRequest.Name); err != nil {
			return ctrl.Result{}, fmt.Errorf("set active annotation on node %q: %w", n, err)
		}
	}

	validationRequest.Status.Phase = v1alpha1.PhaseRunning
	validationRequest.Status.Skipped = buildSkippedStatus(validationRequest.Status.Skipped, deletedNodes, skippedTests)

	if err := r.startPendingTestGroups(ctx, validationRequest); err != nil {
		return ctrl.Result{}, err
	}

	// If we successfully create a TestGroup resource but fail to update the ValidationRequest to track that object, we'll
	// discover the object already exists because we use fixed resource naming per TestGroup attempt. In this case,
	// we'll inherit the existing resource on the re-queue and retry the status update for the already-existing object.
	if err := r.Status().Update(ctx, validationRequest); err != nil {
		return ctrl.Result{}, fmt.Errorf("update ValidationRequest %q status to running: %w",
			validationRequest.Name, err)
	}

	return ctrl.Result{}, nil
}

func (r *ValidationRequestReconciler) reconcileTestGroups(ctx context.Context,
	validationRequest *v1alpha1.ValidationRequest) (hasFailed, hasRunning, hasPending bool, err error) {
	for i := range validationRequest.Status.TestGroups {
		currentTestGroup := &validationRequest.Status.TestGroups[i]
		// It's possible we keep a running TestGroup running, move to failed, or move to pending. As a result, we should
		// call reconcileRunningTestGroup prior to checking its current phase.
		if currentTestGroup.Phase == v1alpha1.PhaseRunning {
			if err := r.reconcileRunningTestGroup(ctx, validationRequest, currentTestGroup); err != nil {
				return false, false, false, err
			}
		}

		switch currentTestGroup.Phase {
		case v1alpha1.PhaseFailed:
			hasFailed = true
		case v1alpha1.PhaseRunning:
			hasRunning = true
		case v1alpha1.PhasePending:
			hasPending = true
		case v1alpha1.PhaseSucceeded:
		}
	}

	return hasFailed, hasRunning, hasPending, nil
}

func (r *ValidationRequestReconciler) reconcileRunningTestGroup(ctx context.Context,
	validationRequest *v1alpha1.ValidationRequest, currentTestGroup *v1alpha1.TestGroupStatus) error {
	testGroupAttempt := &currentTestGroup.Attempts[len(currentTestGroup.Attempts)-1]

	testProviderConfigForGroup, ok := r.Config.Validation.Spec.Providers[currentTestGroup.Provider]
	if !ok {
		return fmt.Errorf("provider %q referenced by test group %q not found in ValidationConfiguration",
			currentTestGroup.Provider, currentTestGroup.Name)
	}

	timedOut := time.Since(testGroupAttempt.StartTime.Time) >=
		time.Duration(testProviderConfigForGroup.TimeoutSeconds)*time.Second

	newTestGroupPhaseIfAttemptFailed := newTestGroupPhaseAfterAttempt(len(currentTestGroup.Attempts),
		testProviderConfigForGroup.Retries)

	deletedNodes, nodesFailingReadiness, err := r.fetchDeletedAndNotReadyNodes(ctx, currentTestGroup)
	if err != nil {
		return fmt.Errorf("checking group nodes: %w", err)
	}

	testGroupObjectSucceeded, testGroupObjectFailed, err := r.checkAttemptObjectStatus(ctx, validationRequest,
		currentTestGroup, testGroupAttempt.ObjectName)
	if err != nil {
		return err
	}

	var failedNodes []string

	var newGroupPhase, attemptPhase v1alpha1.Phase

	var attemptFailureReason v1alpha1.FailureReason

	// Ordering of checks:
	// 1. NodeDeleted must be checked first. If we have exhausted all retries, the deleted nodes cause us to drop below
	// MinimumNodesPerBatch, the BatchFailurePolicy is ignore, and there's no remaining tests, we will mark the overall
	// TestGroup as successful. In other words, the deleted nodes case is the only case where a failed attempt could
	// result in the TestGroup phase transitioning to successful rather than failed or back to pending. Note that a
	// BatchMinimumNotMet failure reason is not possible for any TestGroup after the ValidationRequest transitions to
	// running and this reason will only be reflected during buildInitialTestGroups. As a result, any running or
	// pending TestGroup that encounters a deleted node will show the NodeDeleted reason regardless of the batch
	// failure policy.
	// 2. Succeeded must be checked before TestTimeout. TestTimeout failures occur when the duration between the
	// attempt's start time and the current time is greater than the provider's timeout. Reconciling delays could result
	// in a duration that exceeds the provider timeout even if the TestGroup attempt completed successfully within
	// the timeout.
	switch {
	case len(deletedNodes) > 0:
		failedNodes = deletedNodes
		newGroupPhase = removeDeletedNodesFromTestGroup(ctx, validationRequest, currentTestGroup, deletedNodes, r.Config)
		attemptPhase = v1alpha1.PhaseFailed
		attemptFailureReason = v1alpha1.FailureReasonNodeDeleted
	case len(nodesFailingReadiness) > 0:
		failedNodes = nodesFailingReadiness
		newGroupPhase = newTestGroupPhaseIfAttemptFailed
		attemptPhase = v1alpha1.PhaseFailed
		attemptFailureReason = v1alpha1.FailureReasonNodeReadinessViolation
	case testGroupObjectSucceeded:
		newGroupPhase = v1alpha1.PhaseSucceeded
		attemptPhase = v1alpha1.PhaseSucceeded
	case timedOut:
		newGroupPhase = newTestGroupPhaseIfAttemptFailed
		attemptPhase = v1alpha1.PhaseFailed
		attemptFailureReason = v1alpha1.FailureReasonTestTimeout
	case testGroupObjectFailed:
		newGroupPhase = newTestGroupPhaseIfAttemptFailed
		attemptPhase = v1alpha1.PhaseFailed
		attemptFailureReason = v1alpha1.FailureReasonTestFailed
	default:
		return nil
	}

	return r.finalizeTestGroupAttempt(ctx, validationRequest.Name, currentTestGroup, testGroupAttempt, newGroupPhase,
		attemptPhase, attemptFailureReason, failedNodes)
}

// checkAttemptObjectStatus reads the provider object status of an attempt. A missing provider object reads as a
// failure, but it is also what a finished and cleaned up attempt looks like, so a failure is only reported if the
// ValidationRequest is current.
func (r *ValidationRequestReconciler) checkAttemptObjectStatus(ctx context.Context,
	validationRequest *v1alpha1.ValidationRequest, testGroup *v1alpha1.TestGroupStatus,
	objectName string) (bool, bool, error) {
	succeeded, failed, err := r.checkTestGroupObjectStatus(ctx, testGroup, objectName)
	if err != nil {
		return false, false, fmt.Errorf("checking provider resource: %w", err)
	}

	if failed {
		if err := r.checkValidationRequestIsCurrent(ctx, validationRequest); err != nil {
			return false, false, err
		}
	}

	return succeeded, failed, nil
}

func (r *ValidationRequestReconciler) finalizeTestGroupAttempt(ctx context.Context, validationRequestName string,
	currentTestGroup *v1alpha1.TestGroupStatus, testGroupAttempt *v1alpha1.AttemptStatus,
	newGroupPhase, attemptPhase v1alpha1.Phase, attemptFailureReason v1alpha1.FailureReason,
	failedNodes []string) error {
	currentTestGroup.Phase = newGroupPhase
	testGroupAttempt.Phase = attemptPhase
	testGroupAttempt.FailureReason = attemptFailureReason
	now := metav1.Now()
	testGroupAttempt.EndTime = &now
	testGroupAttempt.FailedNodes = failedNodes

	slog.InfoContext(ctx, "TestGroup attempt finished", "validationRequest", validationRequestName,
		"testGroup", currentTestGroup.Name, "phase", attemptPhase, "failureReason", attemptFailureReason,
		"failedNodes", failedNodes)

	return nil
}

// checkValidationRequestIsCurrent does a live read to reject a cached ValidationRequest that is behind the API server.
// Acting on one could fail an attempt that already passed and create an untracked retry object before the status
// write conflicts.
func (r *ValidationRequestReconciler) checkValidationRequestIsCurrent(ctx context.Context,
	validationRequest *v1alpha1.ValidationRequest) error {
	var live v1alpha1.ValidationRequest
	if err := r.APIReader.Get(ctx, client.ObjectKeyFromObject(validationRequest), &live); err != nil {
		return fmt.Errorf("get ValidationRequest %q: %w", validationRequest.Name, err)
	}

	if live.ResourceVersion != validationRequest.ResourceVersion {
		return fmt.Errorf("ValidationRequest %q is stale: read resourceVersion %s, current is %s",
			validationRequest.Name, validationRequest.ResourceVersion, live.ResourceVersion)
	}

	return nil
}

// cleanupPersistedTestGroupObjects cleans up using the ValidationRequest as stored in the API server, so it only acts
// on attempt results that are already durable.
func (r *ValidationRequestReconciler) cleanupPersistedTestGroupObjects(ctx context.Context, name string) error {
	var persisted v1alpha1.ValidationRequest
	if err := r.Get(ctx, client.ObjectKey{Name: name}, &persisted); err != nil {
		return client.IgnoreNotFound(fmt.Errorf("get ValidationRequest %q: %w", name, err))
	}

	_, err := r.cleanupFinishedTestGroupObjects(ctx, &persisted)

	return err
}

// cleanupFinishedTestGroupObjects runs only after attempt status has been persisted. Keeping the
// provider object until then lets a reconcile retry recover its result after a status conflict.
func (r *ValidationRequestReconciler) cleanupFinishedTestGroupObjects(ctx context.Context,
	validationRequest *v1alpha1.ValidationRequest) (bool, error) {
	pending := false

	for i := range validationRequest.Status.TestGroups {
		group := &validationRequest.Status.TestGroups[i]
		if len(group.Attempts) == 0 {
			continue
		}

		attempt := group.Attempts[len(group.Attempts)-1]
		if attempt.ObjectName == "" ||
			(attempt.Phase != v1alpha1.PhaseSucceeded && attempt.Phase != v1alpha1.PhaseFailed) {
			continue
		}

		// A provider removed from the configuration has no GVK to look the object up with. The ValidationRequest owns
		// the object, so owner garbage collection removes it.
		cfg, ok := r.Config.Validation.Spec.Providers[group.Provider]
		if !ok {
			continue
		}

		// The attempt name can now belong to another request. Only delete a resource we still own.
		gone, err := r.cancelProviderObject(ctx, validationRequest, providerGVK(cfg), attempt.ObjectName)
		if err != nil {
			return false, err
		}

		if !gone && providerInterrupted(attempt.FailureReason) {
			pending = true
		}
	}

	return pending, nil
}

// These failures come from the controller, so the provider can still have running work.
func providerInterrupted(reason v1alpha1.FailureReason) bool {
	return reason == v1alpha1.FailureReasonTestTimeout || reason == v1alpha1.FailureReasonNodeReadinessViolation ||
		reason == v1alpha1.FailureReasonNodeDeleted
}

// Reserve nodes before starting any group, including earlier groups in the list.
// A provider awaiting deletion blocks overlapping groups without consuming a running slot.
func (r *ValidationRequestReconciler) occupiedNodes(ctx context.Context,
	vr *v1alpha1.ValidationRequest) (map[string]bool, int, error) {
	nodes := make(map[string]bool)
	running := 0

	for i := range vr.Status.TestGroups {
		group := &vr.Status.TestGroups[i]
		if group.Phase == v1alpha1.PhaseRunning {
			running++
		} else {
			held, err := r.awaitingProviderDeletion(ctx, vr, group)
			if err != nil {
				return nil, 0, err
			}

			if !held {
				continue
			}
		}

		for _, node := range group.Nodes {
			nodes[node] = true
		}
	}

	return nodes, running, nil
}

func (r *ValidationRequestReconciler) startPendingTestGroups(ctx context.Context,
	validationRequest *v1alpha1.ValidationRequest) error {
	runningTestGroupNodes, runningTestGroupsCount, err := r.occupiedNodes(ctx, validationRequest)
	if err != nil {
		return err
	}

	for i := range validationRequest.Status.TestGroups {
		if runningTestGroupsCount >= r.Config.Validation.Spec.MaxConcurrentGroups {
			return nil
		}

		currentPendingTestGroup := &validationRequest.Status.TestGroups[i]
		if currentPendingTestGroup.Phase != v1alpha1.PhasePending {
			continue
		}

		started, err := r.startPendingTestGroup(ctx, validationRequest, currentPendingTestGroup, runningTestGroupNodes)
		if err != nil {
			return err
		}

		if started {
			runningTestGroupsCount++
		}
	}

	return nil
}

func (r *ValidationRequestReconciler) startPendingTestGroup(ctx context.Context,
	validationRequest *v1alpha1.ValidationRequest, currentPendingTestGroup *v1alpha1.TestGroupStatus,
	runningTestGroupNodes map[string]bool) (bool, error) {
	for _, n := range currentPendingTestGroup.Nodes {
		if runningTestGroupNodes[n] {
			return false, nil
		}
	}

	isBlocked, err := r.checkPendingTestGroupBlocked(ctx, validationRequest, currentPendingTestGroup)
	if err != nil || isBlocked {
		return false, err
	}

	objectName := attemptObjectName(validationRequest.Name, currentPendingTestGroup.Name,
		len(currentPendingTestGroup.Attempts)+1)
	if err := r.createTestGroupObject(ctx, validationRequest, currentPendingTestGroup, objectName); err != nil {
		return false, fmt.Errorf("creating provider resource for group %q: %w", currentPendingTestGroup.Name, err)
	}

	slog.InfoContext(ctx, "TestGroup running", "validationRequest", validationRequest.Name,
		"testGroup", currentPendingTestGroup.Name, "provider", currentPendingTestGroup.Provider,
		"tests", currentPendingTestGroup.Tests, "nodes", currentPendingTestGroup.Nodes,
		"attempt", len(currentPendingTestGroup.Attempts)+1)

	now := metav1.Now()
	currentPendingTestGroup.Attempts = append(currentPendingTestGroup.Attempts, v1alpha1.AttemptStatus{
		ObjectName: objectName,
		Phase:      v1alpha1.PhaseRunning,
		StartTime:  &now,
	})
	currentPendingTestGroup.Phase = v1alpha1.PhaseRunning

	for _, n := range currentPendingTestGroup.Nodes {
		runningTestGroupNodes[n] = true
	}

	return true, nil
}

func (r *ValidationRequestReconciler) checkPendingTestGroupBlocked(ctx context.Context,
	validationRequest *v1alpha1.ValidationRequest,
	currentPendingTestGroup *v1alpha1.TestGroupStatus) (bool, error) {
	deletedNodes, nodesFailingReadiness, err := r.fetchDeletedAndNotReadyNodes(ctx, currentPendingTestGroup)
	if err != nil {
		return false, fmt.Errorf("checking group nodes for %q: %w", currentPendingTestGroup.Name, err)
	}

	if len(deletedNodes) > 0 {
		nextPhase := removeDeletedNodesFromTestGroup(ctx, validationRequest, currentPendingTestGroup, deletedNodes, r.Config)
		if nextPhase != v1alpha1.PhasePending {
			return true, nil
		}
	}

	return len(nodesFailingReadiness) > 0, nil
}

func terminalPhase(hasFailedTestGroups bool, validationRequest *v1alpha1.ValidationRequest) v1alpha1.Phase {
	if hasFailedTestGroups && !allNodesSkipped(validationRequest) {
		return v1alpha1.PhaseFailed
	}

	return v1alpha1.PhaseSucceeded
}

// A cleanup wait must not delay another group's timeout.
func (r *ValidationRequestReconciler) nextRequeueAfter(
	validationRequest *v1alpha1.ValidationRequest, pendingCleanup bool) time.Duration {
	var nextTestGroupTimeout time.Duration
	if pendingCleanup {
		nextTestGroupTimeout = providerCleanupRequeue
	}

	for _, currentTestGroup := range validationRequest.Status.TestGroups {
		remaining := r.testGroupTimeoutRemaining(currentTestGroup)
		if remaining > 0 && (nextTestGroupTimeout == 0 || remaining < nextTestGroupTimeout) {
			nextTestGroupTimeout = remaining
		}
	}

	return nextTestGroupTimeout
}

func (r *ValidationRequestReconciler) testGroupTimeoutRemaining(g v1alpha1.TestGroupStatus) time.Duration {
	if g.Phase != v1alpha1.PhaseRunning {
		return 0
	}

	providerCfg := r.Config.Validation.Spec.Providers[g.Provider]
	if providerCfg.TimeoutSeconds <= 0 {
		return 0
	}

	timeout := time.Duration(providerCfg.TimeoutSeconds) * time.Second

	attempt := g.Attempts[len(g.Attempts)-1]

	remaining := time.Until(attempt.StartTime.Add(timeout))
	if remaining <= 0 {
		remaining = time.Second
	}

	return remaining
}
