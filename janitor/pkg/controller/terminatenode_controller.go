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

// nolint:wsl,lll,gocognit,cyclop,gocyclo,nestif // Business logic migrated from old code
package controller

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"time"

	"log/slog"

	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	cspv1alpha1 "github.com/nvidia/nvsentinel/api/gen/go/csp/v1alpha1"
	"github.com/nvidia/nvsentinel/commons/pkg/distributedlock"
	"github.com/nvidia/nvsentinel/commons/pkg/tracing"
	janitordgxcnvidiacomv1alpha1 "github.com/nvidia/nvsentinel/janitor/api/v1alpha1"
	grpcclient "github.com/nvidia/nvsentinel/janitor/pkg/client"
	"github.com/nvidia/nvsentinel/janitor/pkg/config"
	"github.com/nvidia/nvsentinel/janitor/pkg/metrics"
)

// TerminateNodeReconciler manages the terminate node operation.
type TerminateNodeReconciler struct {
	client.Client
	Scheme        *runtime.Scheme
	Config        *config.TerminateNodeControllerConfig
	NodeLock      distributedlock.NodeLock
	LockNamespace string

	// dialProviderFunc overrides the default gRPC dial behavior.
	// Used in tests to inject a mock CSP client.
	dialProviderFunc cspProviderDialFunc

	// terminateSessionSpans holds one long-lived "terminate_session" span per CR, keyed by CR name.
	// Started on the first reconcile, ended on completion/failure.
	terminateSessionSpans sync.Map

	// APIReader reads from the API server, not from the cache. The terminate rate limit is seeded
	// through it: at a leader handoff, the cache may not show yet a status that the previous
	// leader wrote just before it stopped. SetupWithManager sets it; without it the seed reads
	// through Client.
	APIReader client.Reader

	// rateLimit paces terminate signals when Config.RateLimit sets a limit. Built on first use.
	rateLimitOnce sync.Once
	rateLimit     *terminateRateLimit
}

// +kubebuilder:rbac:groups=janitor.dgxc.nvidia.com,resources=terminatenodes,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=janitor.dgxc.nvidia.com,resources=terminatenodes/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=janitor.dgxc.nvidia.com,resources=terminatenodes/finalizers,verbs=update
// +kubebuilder:rbac:groups=core,resources=nodes,verbs=get;list;watch;delete
// +kubebuilder:rbac:groups=coordination.k8s.io,resources=leases,verbs=get;list;watch;create;delete

// Steps of the terminate node reconciliation loop:
// 1. Initialize conditions and start time.
// 2. Check if a terminate signal has already been sent.
// 3. Delete the node if it is not ready.
// 4. If node is ready, check for timeout.
// 5. If signal has not been sent, send it to the CSP instance.
// 6. Write status updates to the TerminateNode CR.
//
//nolint:dupl // Structural duplication with RebootNode is acceptable - different business logic
func (r *TerminateNodeReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var terminateNode janitordgxcnvidiacomv1alpha1.TerminateNode
	if err := r.Get(ctx, req.NamespacedName, &terminateNode); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	annotations := terminateNode.GetAnnotations()
	traceID := annotations[tracing.TraceIDAnnotationKey]
	spanID := annotations[tracing.SpanIDAnnotationKey]
	crKey := terminateNode.Name
	completedReconciling := terminateNode.Status.CompletionTime != nil

	if !completedReconciling {
		locked := r.NodeLock.LockNode(ctx, &terminateNode, terminateNode.Spec.NodeName)
		if !locked {
			holder, active, err := activeSameKindHolder(
				ctx, r.Client, r.NodeLock, terminateNode.Spec.NodeName, "TerminateNode",
			)
			if err != nil {
				slog.WarnContext(ctx, "Unable to inspect node lock holder; will retry",
					"node", terminateNode.Spec.NodeName, "error", err)
			} else if active {
				return r.completeDuplicateTermination(ctx, &terminateNode, holder.GetName())
			}

			return ctrl.Result{RequeueAfter: time.Second * 2}, nil
		}

		sessionCtx, _ := r.startTerminateSessionIfNeeded(ctx, crKey, traceID, spanID)

		ctx, span := tracing.StartSpan(sessionCtx, "janitor.terminatenode.reconcile")
		defer span.End()

		result, err := r.reconcileHelper(ctx, &terminateNode)
		// We will always re-queue the object and check if Unlock is needed on the next reconcile rather than
		// re-fetch the object or require reconcileHelper to specify it completed reconciling. If the controller
		// forces a re-queue by returning an error or setting a RequeueAfter, we will respect that re-queue behavior,
		// else we will manually set RequeueAfter. As a result, if the controller doesn't force a re-queue or forces
		// a re-queue by setting Requeue, we will set RequeueAfter. Setting Requeue to true is deprecated
		// and can lead to long reconcile times so we will enforce that RequeueAfter is used.
		if err != nil || result.RequeueAfter > 0 {
			return result, err
		}

		return ctrl.Result{RequeueAfter: time.Second * 2}, nil
	}

	r.endTerminateSession(crKey)

	retryUnlock := r.NodeLock.CheckUnlock(ctx, &terminateNode, terminateNode.Spec.NodeName)
	if retryUnlock {
		return ctrl.Result{RequeueAfter: time.Second * 2}, nil
	}

	return ctrl.Result{}, nil
}

// terminateNotSentCondition returns the NodeTerminated condition, False, for a TerminateNode whose terminate signal was
// not sent. fault-remediation reads NodeTerminated, so a request completed with SignalSent alone stays in progress for
// it, and it never retries the remediation.
func terminateNotSentCondition(reason, message string) metav1.Condition {
	return metav1.Condition{
		Type:               janitordgxcnvidiacomv1alpha1.TerminateNodeConditionNodeTerminated,
		Status:             metav1.ConditionFalse,
		Reason:             reason,
		Message:            message,
		LastTransitionTime: metav1.Now(),
	}
}

func (r *TerminateNodeReconciler) completeDuplicateTermination(
	ctx context.Context, terminateNode *janitordgxcnvidiacomv1alpha1.TerminateNode, holderName string,
) (ctrl.Result, error) {
	terminateNode.SetInitialConditions()
	terminateNode.SetStartTime()
	terminateNode.SetCompletionTime()
	terminateNode.SetCondition(metav1.Condition{
		Type:               janitordgxcnvidiacomv1alpha1.TerminateNodeConditionNodeTerminated,
		Status:             metav1.ConditionFalse,
		Reason:             nodeAlreadyUnderMaintenanceReason,
		Message:            fmt.Sprintf("TerminateNode/%s is active for this node", holderName),
		LastTransitionTime: metav1.Now(),
	})

	if err := r.updateTerminateNodeStatus(ctx, terminateNode); err != nil {
		return ctrl.Result{}, err
	}

	return ctrl.Result{}, nil
}

func (r *TerminateNodeReconciler) updateTerminateNodeStatus(
	ctx context.Context, terminateNode *janitordgxcnvidiacomv1alpha1.TerminateNode,
) error {
	var latest janitordgxcnvidiacomv1alpha1.TerminateNode

	key := client.ObjectKey{Name: terminateNode.Name, Namespace: terminateNode.Namespace}

	if err := r.Get(ctx, key, &latest); err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}

		return fmt.Errorf("getting latest TerminateNode %q: %w", terminateNode.Name, err)
	}

	latest.Status = terminateNode.Status
	if err := r.Status().Update(ctx, &latest); err != nil {
		return fmt.Errorf("updating TerminateNode %q status: %w", terminateNode.Name, err)
	}

	return nil
}

// startTerminateSessionIfNeeded creates or retrieves the long-lived "janitor.terminatenode.terminate_session" span
// for a given TerminateNode CR. On the first call it creates the span and stores it; subsequent calls
// return the existing span. The returned context carries the session span as the active span
// so that child spans (per-reconcile) are nested under it.
func (r *TerminateNodeReconciler) startTerminateSessionIfNeeded(
	ctx context.Context, crKey, traceID, spanID string,
) (context.Context, trace.Span) {
	if existing, ok := r.terminateSessionSpans.Load(crKey); ok {
		span := existing.(trace.Span) //nolint:errcheck,forcetypeassert // value is always trace.Span
		return trace.ContextWithSpan(ctx, span), span
	}

	_, span := tracing.StartSpanWithLinkFromTraceContext(ctx, traceID, spanID, "janitor.terminatenode.terminate_session")

	r.terminateSessionSpans.Store(crKey, span)

	return trace.ContextWithSpan(ctx, span), span
}

// endTerminateSession ends the long-lived session span for a TerminateNode CR.
func (r *TerminateNodeReconciler) endTerminateSession(crKey string) {
	val, ok := r.terminateSessionSpans.LoadAndDelete(crKey)
	if !ok {
		return
	}

	span, _ := val.(trace.Span) //nolint:errcheck,forcetypeassert // value is always trace.Span
	if span == nil {
		return
	}

	span.End()
}

// reconcileHelper contains the main reconciliation logic
func (r *TerminateNodeReconciler) reconcileHelper(
	ctx context.Context, terminateNode *janitordgxcnvidiacomv1alpha1.TerminateNode,
) (ctrl.Result, error) {
	// Take a deep copy to compare against at the end
	originalTerminateNode := terminateNode.DeepCopy()

	var result ctrl.Result

	// Initialize conditions if not already set
	terminateNode.SetInitialConditions()

	// Set the start time if it is not already set
	terminateNode.SetStartTime()

	// Get the node to terminate
	node := &corev1.Node{}
	if err := r.Get(ctx, client.ObjectKey{Name: terminateNode.Spec.NodeName}, node); err != nil {
		if apierrors.IsNotFound(err) {
			// Node is already deleted, which is the desired state. Do not return an error.
			node = nil
		} else {
			span := tracing.SpanFromContext(ctx)
			span.SetAttributes(
				attribute.String("janitor.error.type", "node_fetch_failed"),
				attribute.String("janitor.error.message", err.Error()),
			)
			tracing.RecordError(span, err)

			return ctrl.Result{}, err
		}
	}

	// Create a fresh gRPC connection per reconciliation so that rotated
	// CA bundles and SA tokens are picked up from disk automatically.
	cspClient, cleanup, err := r.dialProvider(ctx)
	if err != nil {
		span := tracing.SpanFromContext(ctx)
		span.SetAttributes(
			attribute.String("janitor.error.type", "dial_csp_provider_failed"),
			attribute.String("janitor.error.message", err.Error()),
		)
		tracing.RecordError(span, err)

		return ctrl.Result{}, fmt.Errorf("dial csp-provider: %w", err)
	}
	defer cleanup()

	crKey := terminateNode.Name

	if terminateNode.IsTerminateInProgress() {
		// nolint:gocritic // the if/else chain is fine
		if node == nil {
			terminateNode.SetCompletionTime()
			terminateNode.SetCondition(metav1.Condition{
				Type:               janitordgxcnvidiacomv1alpha1.TerminateNodeConditionNodeTerminated,
				Status:             metav1.ConditionTrue,
				Reason:             conditionReasonSucceeded,
				Message:            "CSP instance deleted and Kubernetes node removed.",
				LastTransitionTime: metav1.Now(),
			})

			// Record successful termination metrics
			metrics.GlobalMetrics.IncActionCount(metrics.ActionTypeTerminate, metrics.StatusSucceeded, terminateNode.Spec.NodeName)
			metrics.GlobalMetrics.RecordActionMTTR(metrics.ActionTypeTerminate, time.Since(terminateNode.CreationTimestamp.Time))

			result = ctrl.Result{} // Don't requeue on success
		} else if isNodeNotReady(node) {
			slog.InfoContext(ctx, "Node reached not ready state, deleting from cluster", "node", terminateNode.Spec.NodeName)

			if err := r.Delete(ctx, node); err != nil {
				slog.ErrorContext(ctx, "failed to delete node from cluster", "node", node.Name, "error", err)

				span := tracing.SpanFromContext(ctx)
				span.SetAttributes(
					attribute.String("janitor.error.type", "node_delete_failed"),
					attribute.String("janitor.error.message", err.Error()),
				)
				tracing.RecordError(span, err)

				return ctrl.Result{}, err
			}

			// Update status
			terminateNode.SetCompletionTime()
			terminateNode.SetCondition(metav1.Condition{
				Type:               janitordgxcnvidiacomv1alpha1.TerminateNodeConditionNodeTerminated,
				Status:             metav1.ConditionTrue,
				Reason:             conditionReasonSucceeded,
				Message:            "CSP instance deleted and Kubernetes node removed.",
				LastTransitionTime: metav1.Now(),
			})

			// Record successful termination metrics
			metrics.GlobalMetrics.IncActionCount(metrics.ActionTypeTerminate, metrics.StatusSucceeded, node.Name)
			metrics.GlobalMetrics.RecordActionMTTR(metrics.ActionTypeTerminate, time.Since(terminateNode.CreationTimestamp.Time))

			result = ctrl.Result{} // Don't requeue on success
		} else if time.Since(terminateSignalSentAt(terminateNode)) > r.getTimeout() {
			slog.ErrorContext(ctx, "Node terminate timed out", "node", node.Name, "timeout", r.getTimeout())

			// Update status
			terminateNode.SetCompletionTime()
			terminateNode.SetCondition(metav1.Condition{
				Type:               janitordgxcnvidiacomv1alpha1.TerminateNodeConditionNodeTerminated,
				Status:             metav1.ConditionFalse,
				Reason:             "Timeout",
				Message:            "Node failed to transition to not ready state after timeout duration",
				LastTransitionTime: metav1.Now(),
			})

			metrics.GlobalMetrics.IncActionCount(metrics.ActionTypeTerminate, metrics.StatusFailed, node.Name)

			result = ctrl.Result{} // Don't requeue on timeout
		} else {
			// Still waiting for terminate to complete
			result = ctrl.Result{RequeueAfter: 30 * time.Second}
		}
	} else {
		// If this case is hit it means that the node did not exist when
		// the CR was created. This case should be handled by the admission webhook.
		if node == nil {
			err := errors.New("node not found and terminate not in progress")

			slog.ErrorContext(ctx, "Node not found for terminate", "node", terminateNode.Spec.NodeName)

			span := tracing.SpanFromContext(ctx)
			span.SetAttributes(
				attribute.String("janitor.error.type", "node_not_found"),
				attribute.String("janitor.error.message", err.Error()),
			)
			tracing.RecordError(span, err)

			return ctrl.Result{}, err
		}

		// Check if signal was already sent (but terminate not in progress due to other issues)
		signalAlreadySent := false

		for _, condition := range terminateNode.Status.Conditions {
			if condition.Type == janitordgxcnvidiacomv1alpha1.TerminateNodeConditionSignalSent && condition.Status == metav1.ConditionTrue {
				signalAlreadySent = true
				break
			}
		}

		if signalAlreadySent {
			// Signal was already sent, just continue monitoring
			slog.DebugContext(ctx, "Terminate signal already sent for node, continuing monitoring", "node", node.Name)

			result = ctrl.Result{RequeueAfter: 30 * time.Second}
		} else {
			switch {
			case *r.Config.ManualMode:
				isManualModeConditionSet := false

				for _, condition := range terminateNode.Status.Conditions {
					if condition.Type == janitordgxcnvidiacomv1alpha1.ManualModeConditionType {
						isManualModeConditionSet = true
						break
					}
				}

				if !isManualModeConditionSet {
					now := metav1.Now()
					terminateNode.SetCondition(metav1.Condition{
						Type:               janitordgxcnvidiacomv1alpha1.ManualModeConditionType,
						Status:             metav1.ConditionTrue,
						Reason:             "OutsideActorRequired",
						Message:            "Janitor is in manual mode, outside actor required to send terminate signal",
						LastTransitionTime: now,
					})
					metrics.GlobalMetrics.IncActionCount(metrics.ActionTypeTerminate, metrics.StatusStarted, node.Name)
				}

				slog.InfoContext(ctx, "Manual mode enabled, janitor will not send terminate signal for node", "node", node.Name)

				result = ctrl.Result{}
			case refuseNodeInService(r.Config.RequireNodeOutOfService, node):
				slog.WarnContext(ctx, "Node is neither cordoned nor quarantined, janitor will not terminate it",
					"node", node.Name)
				terminateNode.SetCompletionTime()
				terminateNode.SetCondition(metav1.Condition{
					Type:               janitordgxcnvidiacomv1alpha1.TerminateNodeConditionSignalSent,
					Status:             metav1.ConditionFalse,
					Reason:             conditionReasonNodeInService,
					Message:            "Node is neither cordoned nor quarantined, refusing to terminate it",
					LastTransitionTime: metav1.Now(),
				})
				terminateNode.SetCondition(terminateNotSentCondition(conditionReasonNodeInService,
					"Node is neither cordoned nor quarantined, refusing to terminate it"))

				result = ctrl.Result{}
			default:
				wait, allowed, limitErr := r.reserveTerminateSignal(ctx, terminateNode)
				if limitErr != nil {
					return ctrl.Result{}, limitErr
				}

				if !allowed {
					limit := r.Config.RateLimit
					slog.InfoContext(ctx, "Terminate rate limit reached, waiting to send terminate signal",
						"node", node.Name, "maxTerminations", limit.MaxTerminations, "window", limit.Window, "wait", wait)
					terminateNode.SetCondition(metav1.Condition{
						Type:   janitordgxcnvidiacomv1alpha1.TerminateNodeConditionSignalSent,
						Status: metav1.ConditionUnknown,
						Reason: conditionReasonRateLimited,
						Message: fmt.Sprintf("Waiting for the terminate rate limit: at most %d terminate signals in %s",
							limit.MaxTerminations, limit.Window),
						LastTransitionTime: metav1.Now(),
					})

					result = ctrl.Result{RequeueAfter: wait}

					break
				}

				slog.InfoContext(ctx, "Sending terminate signal to node", "node", terminateNode.Spec.NodeName)
				metrics.GlobalMetrics.IncActionCount(metrics.ActionTypeTerminate, metrics.StatusStarted, node.Name)

				_, terminateErr := cspClient.SendTerminateSignal(ctx, &cspv1alpha1.SendTerminateSignalRequest{
					NodeName: node.Name,
				})
				if terminateErr != nil {
					r.releaseTerminateSignal(string(terminateNode.UID))
				}

				// Update status based on terminate result
				var signalSentCondition metav1.Condition
				if terminateErr == nil {
					signalSentCondition = metav1.Condition{
						Type:               janitordgxcnvidiacomv1alpha1.TerminateNodeConditionSignalSent,
						Status:             metav1.ConditionTrue,
						Reason:             conditionReasonSucceeded,
						Message:            "Terminate signal sent to CSP",
						LastTransitionTime: metav1.Now(),
					}

					// The hold of this signal lasts as long as its recorded time stays in the window.
					r.recordTerminateSignal(string(terminateNode.UID), signalSentCondition.LastTransitionTime.Time)

					// Continue monitoring if signal was sent successfully
					result = ctrl.Result{RequeueAfter: 30 * time.Second}
				} else {
					signalSentCondition = metav1.Condition{
						Type:               janitordgxcnvidiacomv1alpha1.TerminateNodeConditionSignalSent,
						Status:             metav1.ConditionFalse,
						Reason:             "Failed",
						Message:            terminateErr.Error(),
						LastTransitionTime: metav1.Now(),
					}

					terminateNode.SetCompletionTime()
					terminateNode.SetCondition(terminateNotSentCondition("Failed", terminateErr.Error()))

					// Don't requeue on failure
					result = ctrl.Result{}

					metrics.GlobalMetrics.IncActionCount(metrics.ActionTypeTerminate, metrics.StatusFailed, node.Name)

					span := tracing.SpanFromContext(ctx)
					span.SetAttributes(
						attribute.String("janitor.error.type", "terminate_signal_failed"),
						attribute.String("janitor.error.message", terminateErr.Error()),
					)
					tracing.RecordError(span, terminateErr)
				}

				terminateNode.SetCondition(signalSentCondition)
			}
		}
	}

	// Compare status to see if anything changed, and push updates if needed
	if !reflect.DeepEqual(originalTerminateNode.Status, terminateNode.Status) {
		// Refresh the object before updating to avoid precondition failures
		var freshTerminateNode janitordgxcnvidiacomv1alpha1.TerminateNode

		objectKey := client.ObjectKey{Name: terminateNode.Name, Namespace: terminateNode.Namespace}
		if err := r.Get(ctx, objectKey, &freshTerminateNode); err != nil {
			if apierrors.IsNotFound(err) {
				slog.DebugContext(ctx, "Post-reconciliation status update: not found, object assumed deleted", "node", terminateNode.Name)

				return ctrl.Result{}, nil
			}

			slog.ErrorContext(ctx, "failed to refresh TerminateNode before status update", "error", err)

			span := tracing.SpanFromContext(ctx)
			span.SetAttributes(
				attribute.String("janitor.error.type", "status_refresh_failed"),
				attribute.String("janitor.error.message", err.Error()),
			)
			tracing.RecordError(span, err)

			return ctrl.Result{}, err
		}

		// Apply status changes to the fresh object
		freshTerminateNode.Status = terminateNode.Status

		if err := r.Status().Update(ctx, &freshTerminateNode); err != nil {
			slog.ErrorContext(ctx, "failed to update TerminateNode status", "error", err)

			span := tracing.SpanFromContext(ctx)
			span.SetAttributes(
				attribute.String("janitor.error.type", "status_update_failed"),
				attribute.String("janitor.error.message", err.Error()),
			)
			tracing.RecordError(span, err)

			return ctrl.Result{}, err
		}

		slog.InfoContext(ctx, "TerminateNode status updated", "node", terminateNode.Spec.NodeName)

		if terminateNode.Status.CompletionTime != nil {
			r.endTerminateSession(crKey)
		}
	}

	return result, nil
}

// terminateSignalSentAt is when the terminate signal was sent, so the timeout covers the wait for
// the instance to go away and not the time a request waited for the rate limit. A request without
// the time falls back to its start time.
func terminateSignalSentAt(terminateNode *janitordgxcnvidiacomv1alpha1.TerminateNode) time.Time {
	for _, condition := range terminateNode.Status.Conditions {
		if condition.Type == janitordgxcnvidiacomv1alpha1.TerminateNodeConditionSignalSent &&
			condition.Status == metav1.ConditionTrue && !condition.LastTransitionTime.IsZero() {
			return condition.LastTransitionTime.Time
		}
	}

	return terminateNode.Status.StartTime.Time
}

// reserveTerminateSignal claims a terminate signal under the rate limit. Without a limit it always
// allows. When the window is full it returns how long the request waits.
func (r *TerminateNodeReconciler) reserveTerminateSignal(
	ctx context.Context, terminateNode *janitordgxcnvidiacomv1alpha1.TerminateNode,
) (time.Duration, bool, error) {
	limit := r.terminateRateLimit()
	if limit == nil {
		return 0, true, nil
	}

	// The first reserve seeds the limit with the signals the statuses record, read from the API
	// server (APIReader). With leader election the controllers start only after this process leads,
	// so the statuses show the signals that earlier processes sent. After that the limit counts in
	// memory.
	if limit.needsSeed() {
		recorded, err := r.recentTerminateSignals(ctx, time.Now().Add(-limit.window))
		if err != nil {
			// The limit is a safety guard: without the recent signals, send nothing and retry.
			return 0, false, fmt.Errorf("list TerminateNodes for the terminate rate limit: %w", err)
		}

		limit.seed(recorded)
	}

	wait, allowed := limit.reserve(string(terminateNode.UID), time.Now())

	return wait, allowed, nil
}

func (r *TerminateNodeReconciler) releaseTerminateSignal(uid string) {
	if limit := r.terminateRateLimit(); limit != nil {
		limit.release(uid)
	}
}

func (r *TerminateNodeReconciler) recordTerminateSignal(uid string, sentAt time.Time) {
	if limit := r.terminateRateLimit(); limit != nil {
		limit.recordSent(uid, sentAt)
	}
}

func (r *TerminateNodeReconciler) terminateRateLimit() *terminateRateLimit {
	r.rateLimitOnce.Do(func() {
		if r.Config == nil || r.Config.RateLimit.MaxTerminations <= 0 {
			return
		}

		window := r.Config.RateLimit.Window
		if window <= 0 {
			window = config.DefaultTerminateRateLimitWindow
		}

		r.rateLimit = newTerminateRateLimit(r.Config.RateLimit.MaxTerminations, window)
	})

	return r.rateLimit
}

// recentTerminateSignals returns the time of every terminate signal sent after since, by
// TerminateNode UID, as the statuses record it. A name can be reused by a new object; a UID cannot.
// It reads through APIReader when one is set.
func (r *TerminateNodeReconciler) recentTerminateSignals(ctx context.Context, since time.Time) (map[string]time.Time, error) {
	reader := client.Reader(r.Client)
	if r.APIReader != nil {
		reader = r.APIReader
	}

	var terminateNodes janitordgxcnvidiacomv1alpha1.TerminateNodeList
	if err := reader.List(ctx, &terminateNodes); err != nil {
		return nil, err
	}

	recorded := make(map[string]time.Time)

	for i := range terminateNodes.Items {
		for _, condition := range terminateNodes.Items[i].Status.Conditions {
			if condition.Type == janitordgxcnvidiacomv1alpha1.TerminateNodeConditionSignalSent &&
				condition.Status == metav1.ConditionTrue && condition.LastTransitionTime.After(since) {
				recorded[string(terminateNodes.Items[i].UID)] = condition.LastTransitionTime.Time
			}
		}
	}

	return recorded, nil
}

// isNodeNotReady returns true if the node is not in Ready state
func isNodeNotReady(node *corev1.Node) bool {
	for _, condition := range node.Status.Conditions {
		if condition.Type == corev1.NodeReady && condition.Status != corev1.ConditionTrue {
			return true
		}
	}

	return false
}

// getTimeout returns the timeout for terminate operations
func (r *TerminateNodeReconciler) getTimeout() time.Duration {
	cfg := r.Config
	if cfg == nil || cfg.Timeout == 0 {
		return 30 * time.Minute // fallback default
	}

	return cfg.Timeout
}

// dialProvider creates a fresh gRPC connection to the CSP provider.
// A new connection is created per reconciliation so that rotated CA bundles
// and SA tokens are picked up from disk automatically without watchers.
//
//nolint:dupl // Structural duplication with RebootNode is acceptable - same dial pattern
func (r *TerminateNodeReconciler) dialProvider(ctx context.Context) (cspv1alpha1.CSPProviderServiceClient, func(), error) {
	if r.dialProviderFunc != nil {
		return r.dialProviderFunc(ctx)
	}

	dialOpts, err := grpcclient.NewCSPProviderDialOptions(r.Config.CSPProviderCAPath, r.Config.CSPProviderInsecure)
	if err != nil {
		return nil, nil, fmt.Errorf("create dial options: %w", err)
	}

	dialOpts = append(dialOpts, grpc.WithStatsHandler(otelgrpc.NewClientHandler()))

	if !r.Config.CSPProviderInsecure {
		tokenPath := r.Config.CSPProviderTokenPath
		if tokenPath == "" {
			tokenPath = grpcclient.DefaultSATokenPath
		}

		dialOpts = append(dialOpts,
			grpc.WithUnaryInterceptor(grpcclient.TokenInterceptor(tokenPath)))
	}

	conn, err := grpc.NewClient(r.Config.CSPProviderHost, dialOpts...)
	if err != nil {
		return nil, nil, fmt.Errorf("dial csp-provider: %w", err)
	}

	return cspv1alpha1.NewCSPProviderServiceClient(conn), func() { conn.Close() }, nil
}

// SetupWithManager sets up the controller with the Manager.
func (r *TerminateNodeReconciler) SetupWithManager(mgr ctrl.Manager) error {
	slog.Info("Configuring CSP provider connection",
		"host", r.Config.CSPProviderHost,
		"insecure", r.Config.CSPProviderInsecure)

	if !r.Config.CSPProviderInsecure {
		tokenPath := r.Config.CSPProviderTokenPath
		if tokenPath == "" {
			tokenPath = grpcclient.DefaultSATokenPath
		}

		slog.Info("CSP provider gRPC auth enabled", "tokenPath", tokenPath)
	}

	// Initialize NodeLock for distributed locking across maintenance operations
	r.NodeLock = distributedlock.NewNodeLock(
		mgr.GetClient(), mgr.GetScheme(), r.LockNamespace, metrics.JanitorLockMetrics{},
	)

	if r.APIReader == nil {
		r.APIReader = mgr.GetAPIReader()
	}

	return ctrl.NewControllerManagedBy(mgr).
		For(&janitordgxcnvidiacomv1alpha1.TerminateNode{}).
		Named("terminatenode").
		Complete(r)
}
