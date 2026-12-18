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
package controller

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"

	"github.com/nvidia/nvsentinel/commons/pkg/healthpub"
	"github.com/nvidia/nvsentinel/health-monitors/kubernetes-object-monitor/pkg/annotations"
	"github.com/nvidia/nvsentinel/health-monitors/kubernetes-object-monitor/pkg/config"
	"github.com/nvidia/nvsentinel/health-monitors/kubernetes-object-monitor/pkg/metrics"
	"github.com/nvidia/nvsentinel/health-monitors/kubernetes-object-monitor/pkg/policy"
)

type HealthEventPublisher interface {
	PublishHealthEvent(
		ctx context.Context,
		policy *config.Policy,
		nodeName string,
		isHealthy bool,
		resourceInfo *config.ResourceInfo,
	) error
}

type annotationUpdate struct {
	matched   bool
	targetUID types.UID
}

type ResourceReconciler struct {
	client.Client
	evaluator     *policy.Evaluator
	publisher     HealthEventPublisher
	annotationMgr *annotations.Manager
	policies      []config.Policy
	gvk           schema.GroupVersionKind
	// A resource can move before its previous node recovers.
	matchStates map[string][]string
	// Retry annotation failures without publishing an accepted event again.
	pendingAnnotations map[string]map[string]annotationUpdate
	matchStatesMu      sync.RWMutex
}

func NewResourceReconciler(
	c client.Client,
	evaluator *policy.Evaluator,
	pub HealthEventPublisher,
	annotationMgr *annotations.Manager,
	policies []config.Policy,
	gvk schema.GroupVersionKind,
) *ResourceReconciler {
	return &ResourceReconciler{
		Client:             c,
		evaluator:          evaluator,
		publisher:          pub,
		annotationMgr:      annotationMgr,
		policies:           policies,
		gvk:                gvk,
		matchStates:        make(map[string][]string),
		pendingAnnotations: make(map[string]map[string]annotationUpdate),
	}
}

// RestoreState restores matches from a single-target caller.
func (r *ResourceReconciler) RestoreState(allMatches map[string]string) []event.GenericEvent {
	matches := make(map[string][]string, len(allMatches))
	for key, node := range allMatches {
		matches[key] = []string{node}
	}

	return r.RestoreMatches(matches)
}

// RestoreMatches restores all nodes that an earlier run saved in node annotations.
// It keeps only the matches of the enabled policies of this reconciler, and returns one
// event for each of them. The caller sends the events to the controller, so that each
// restored resource is reconciled once after the cache syncs. A resource that was
// deleted while the monitor was stopped produces no delete event, and this reconcile is
// what publishes its healthy event.
func (r *ResourceReconciler) RestoreMatches(allMatches map[string][]string) []event.GenericEvent {
	r.matchStatesMu.Lock()
	defer r.matchStatesMu.Unlock()

	var events []event.GenericEvent

	for stateKey, nodes := range allMatches {
		obj, ok := r.objectForStateKey(stateKey)
		if !ok {
			continue
		}

		r.matchStates[stateKey] = slices.Clone(nodes)

		events = append(events, event.GenericEvent{Object: obj})
	}

	slog.Info("Restored policy match state from annotations", "gvk", r.gvk.String(), "matches", len(events))

	return events
}

// objectForStateKey reverses getStateKey for the enabled policies of this reconciler.
// It returns an object that holds only the GVK, the namespace and the name.
func (r *ResourceReconciler) objectForStateKey(stateKey string) (*unstructured.Unstructured, bool) {
	for i := range r.policies {
		p := &r.policies[i]
		if !p.Enabled {
			continue
		}

		objectKey, ok := strings.CutPrefix(stateKey, p.Name+"/")
		if !ok {
			continue
		}

		obj := &unstructured.Unstructured{}
		obj.SetGroupVersionKind(r.gvk)

		if namespace, name, namespaced := strings.Cut(objectKey, "/"); namespaced {
			obj.SetNamespace(namespace)
			obj.SetName(name)
		} else {
			obj.SetName(objectKey)
		}

		return obj, true
	}

	return nil, false
}

func (r *ResourceReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(r.gvk)

	if err := r.Get(ctx, req.NamespacedName, obj); err != nil {
		return r.handleGetError(ctx, err, req)
	}

	var retryErr error

	for _, p := range r.policies {
		if !p.Enabled {
			continue
		}

		if !p.Resource.MatchesNamespace(obj.GetNamespace()) {
			continue
		}

		// A failed annotation write must not block a later resource transition.
		retryErr = errors.Join(retryErr, r.retryAnnotations(ctx, r.getStateKey(&p, obj)))

		if err := r.reconcilePolicy(ctx, &p, obj); err != nil {
			slog.Error("Failed to reconcile policy", "policy", p.Name, "resource", req.NamespacedName, "error", err)
			metrics.ReconciliationErrors.WithLabelValues(r.gvk.Kind, "policy_reconcile_error").Inc()

			// CEL errors need a resource change. Requeue failed deliveries and annotation writes.
			if !errors.Is(err, policy.ErrPredicate) && !errors.Is(err, policy.ErrNodeAssociation) &&
				!errors.Is(err, healthpub.ErrPublishRejected) {
				retryErr = errors.Join(retryErr, err)
			}
		}
	}

	return ctrl.Result{}, retryErr
}

func (r *ResourceReconciler) handleGetError(ctx context.Context, err error, req ctrl.Request) (ctrl.Result, error) {
	if client.IgnoreNotFound(err) == nil {
		return ctrl.Result{}, r.cleanupDeletedResource(ctx, req)
	}

	metrics.ReconciliationErrors.WithLabelValues(r.gvk.Kind, "get_resource_error").Inc()

	return ctrl.Result{}, fmt.Errorf("failed to get resource: %w", err)
}

func (r *ResourceReconciler) matchedNodes(stateKey string) []string {
	r.matchStatesMu.RLock()
	defer r.matchStatesMu.RUnlock()

	return slices.Clone(r.matchStates[stateKey])
}

func (r *ResourceReconciler) forgetMatch(stateKey, nodeName string) {
	r.matchStatesMu.Lock()
	defer r.matchStatesMu.Unlock()

	nodes := slices.DeleteFunc(r.matchStates[stateKey], func(node string) bool { return node == nodeName })
	if len(nodes) == 0 {
		delete(r.matchStates, stateKey)
	} else {
		r.matchStates[stateKey] = nodes
	}
}

// Deletion releases every match for this resource, even with a recovery predicate.
func (r *ResourceReconciler) cleanupDeletedResource(ctx context.Context, req ctrl.Request) error {
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(r.gvk)
	obj.SetNamespace(req.Namespace)
	obj.SetName(req.Name)

	var retryErr error

	for _, p := range r.policies {
		if !p.Enabled || !p.Resource.MatchesNamespace(req.Namespace) {
			continue
		}

		stateKey := r.getStateKey(&p, obj)
		if r.gvk.Kind == "Node" {
			// The deleted node cannot receive a healthy event or an annotation update.
			r.forgetMatch(stateKey, req.Name)
		}

		retryErr = errors.Join(retryErr, r.retryAnnotations(ctx, stateKey))
		err := r.releaseMatches(ctx, &p, obj, r.matchedNodes(stateKey))
		retryErr = errors.Join(retryErr, err)
	}

	return retryErr
}

func (r *ResourceReconciler) resourceInfo(obj *unstructured.Unstructured) *config.ResourceInfo {
	return &config.ResourceInfo{
		Group:     r.gvk.Group,
		Version:   r.gvk.Version,
		Kind:      r.gvk.Kind,
		Namespace: obj.GetNamespace(),
		Name:      obj.GetName(),
	}
}

func (r *ResourceReconciler) reconcilePolicy(
	ctx context.Context,
	p *config.Policy,
	obj *unstructured.Unstructured,
) error {
	matched, nodeName, err := r.evaluator.Evaluate(ctx, p.Name, obj)
	if err != nil {
		reason := "cel_error"
		if errors.Is(err, policy.ErrNodeAssociation) {
			reason = "node_association_error"
		}

		metrics.PolicyEvaluationErrors.WithLabelValues(p.Name, reason).Inc()

		return err
	}

	stateKey := r.getStateKey(p, obj)
	nodes := r.matchedNodes(stateKey)

	if !matched {
		return r.handlePredicateCleared(ctx, p, obj, nodes)
	}

	// Deliver the new fault before releasing any previous node. If the release
	// fails, both annotations survive a restart and only the release is retried.
	if !slices.Contains(nodes, nodeName) {
		if err := r.handleUnhealthyTransition(ctx, p, nodeName, stateKey, r.resourceInfo(obj)); err != nil {
			return err
		}
	}

	// Never release a previous match while the replacement is not durable.
	// A change of association alone does not satisfy a recovery predicate.
	if p.RecoveryPredicate != nil || (len(nodes) > 1 && r.pendingReplacement(stateKey, nodeName)) {
		return nil
	}

	previous := slices.DeleteFunc(nodes, func(node string) bool { return node == nodeName })

	return r.releaseMatches(ctx, p, obj, previous)
}

func (r *ResourceReconciler) handlePredicateCleared(
	ctx context.Context,
	p *config.Policy,
	obj *unstructured.Unstructured,
	nodes []string,
) error {
	if len(nodes) == 0 {
		return nil
	}

	recovered, err := r.evaluator.EvaluateRecoveryPredicate(ctx, p.Name, obj)
	if err != nil {
		metrics.PolicyEvaluationErrors.WithLabelValues(p.Name, "recovery_predicate_error").Inc()

		return fmt.Errorf("%w: recovery predicate evaluation failed: %w", policy.ErrPredicate, err)
	}

	if !recovered {
		return nil
	}

	return r.releaseMatches(ctx, p, obj, nodes)
}

func (r *ResourceReconciler) releaseMatches(
	ctx context.Context,
	p *config.Policy,
	obj *unstructured.Unstructured,
	nodes []string,
) error {
	var retryErr error

	for _, node := range nodes {
		err := r.handleHealthyTransition(ctx, p, node, r.getStateKey(p, obj), r.resourceInfo(obj))
		retryErr = errors.Join(retryErr, err)
	}

	return retryErr
}

func (r *ResourceReconciler) handleUnhealthyTransition(
	ctx context.Context,
	p *config.Policy,
	nodeName string,
	stateKey string,
	resourceInfo *config.ResourceInfo,
) error {
	update := annotationUpdate{matched: true}

	if len(r.matchedNodes(stateKey)) > 0 {
		// The connector can accept a report for a missing node without storing it.
		// Require the same live node before publication and at the annotation write.
		target, err := r.annotationMgr.LiveTarget(ctx, nodeName)
		if err != nil {
			return err
		}

		update.targetUID = target.UID
	}

	if err := r.publisher.PublishHealthEvent(ctx, p, nodeName, false, resourceInfo); err != nil {
		// A rejected replacement must not release an existing match.
		if !rejectedForGood(err, p, nodeName, "unhealthy") || update.targetUID != "" {
			return fmt.Errorf("failed to publish unhealthy event: %w", err)
		}
	}

	r.matchStatesMu.Lock()
	r.matchStates[stateKey] = append(r.matchStates[stateKey], nodeName)
	r.matchStatesMu.Unlock()

	metrics.PolicyMatches.WithLabelValues(p.Name, nodeName, r.gvk.Kind).Inc()

	return r.saveAnnotation(ctx, stateKey, nodeName, update)
}

// rejectedForGood reports whether the platform connector refused the events
// for good, counting the rejection and logging it: a requeue would get the
// same answer, so the caller lets the state advance. Any other publish error
// is counted as a gRPC error and left to the caller to return.
func rejectedForGood(err error, p *config.Policy, nodeName, kind string) bool {
	if !errors.Is(err, healthpub.ErrPublishRejected) {
		metrics.HealthEventsPublishErrors.WithLabelValues(p.Name, "grpc_error").Inc()

		return false
	}

	metrics.HealthEventsPublishErrors.WithLabelValues(p.Name, "rejected").Inc()
	slog.Error("Platform connector rejected the event for good; not retrying it",
		"event", kind, "policy", p.Name, "node", nodeName, "error", err)

	return true
}

func (r *ResourceReconciler) handleHealthyTransition(
	ctx context.Context,
	p *config.Policy,
	nodeName string,
	stateKey string,
	resourceInfo *config.ResourceInfo,
) error {
	if err := r.publisher.PublishHealthEvent(ctx, p, nodeName, true, resourceInfo); err != nil {
		if !rejectedForGood(err, p, nodeName, "healthy") {
			return fmt.Errorf("failed to publish healthy event: %w", err)
		}
	}

	r.forgetMatch(stateKey, nodeName)

	return r.saveAnnotation(ctx, stateKey, nodeName, annotationUpdate{})
}

func (r *ResourceReconciler) pendingReplacement(stateKey, nodeName string) bool {
	r.matchStatesMu.RLock()
	defer r.matchStatesMu.RUnlock()

	return r.pendingAnnotations[stateKey][nodeName].targetUID != ""
}

// Retry the annotation alone after a successful publish, unless a replacement
// target vanished. A new node with the same name needs its own report.
func (r *ResourceReconciler) saveAnnotation(
	ctx context.Context, stateKey, nodeName string, update annotationUpdate,
) error {
	err := r.writeAnnotation(ctx, stateKey, nodeName, update)

	gone := update.targetUID != "" && (apierrors.IsNotFound(err) || errors.Is(err, annotations.ErrTargetChanged))
	if gone {
		r.forgetMatch(stateKey, nodeName)
	}

	r.matchStatesMu.Lock()
	defer r.matchStatesMu.Unlock()

	if err != nil && !gone {
		if r.pendingAnnotations[stateKey] == nil {
			r.pendingAnnotations[stateKey] = make(map[string]annotationUpdate)
		}

		r.pendingAnnotations[stateKey][nodeName] = update
	} else {
		delete(r.pendingAnnotations[stateKey], nodeName)

		if len(r.pendingAnnotations[stateKey]) == 0 {
			delete(r.pendingAnnotations, stateKey)
		}
	}

	if err != nil {
		return fmt.Errorf("failed to persist policy match on node %s: %w", nodeName, err)
	}

	return nil
}

func (r *ResourceReconciler) writeAnnotation(
	ctx context.Context, stateKey, nodeName string, update annotationUpdate,
) error {
	switch {
	case update.targetUID != "":
		return r.annotationMgr.AddMatchForUID(ctx, nodeName, stateKey, nodeName, update.targetUID)
	case update.matched:
		return r.annotationMgr.AddMatch(ctx, nodeName, stateKey, nodeName)
	default:
		return r.annotationMgr.RemoveMatch(ctx, nodeName, stateKey)
	}
}

func (r *ResourceReconciler) retryAnnotations(ctx context.Context, stateKey string) error {
	r.matchStatesMu.RLock()
	pending := maps.Clone(r.pendingAnnotations[stateKey])
	r.matchStatesMu.RUnlock()

	var retryErr error

	for node, update := range pending {
		retryErr = errors.Join(retryErr, r.saveAnnotation(ctx, stateKey, node, update))
	}

	return retryErr
}

// getStateKey generates the state key for tracking: policyName/namespace/resourceName
func (r *ResourceReconciler) getStateKey(p *config.Policy, obj *unstructured.Unstructured) string {
	if obj.GetNamespace() != "" {
		return fmt.Sprintf("%s/%s/%s", p.Name, obj.GetNamespace(), obj.GetName())
	}

	return fmt.Sprintf("%s/%s", p.Name, obj.GetName())
}
