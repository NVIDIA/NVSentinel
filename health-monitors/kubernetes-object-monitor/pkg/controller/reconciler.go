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
	"strings"
	"sync"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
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
	matched bool
	target  annotations.Match
}

type ResourceReconciler struct {
	client.Client
	// KeepInitialNode preserves the original association for name-only database reports.
	KeepInitialNode bool

	evaluator     *policy.Evaluator
	publisher     HealthEventPublisher
	annotationMgr *annotations.Manager
	policies      []config.Policy
	gvk           schema.GroupVersionKind
	// A resource can move before its previous node recovers.
	matchStates map[string]map[string]annotations.Match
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
		matchStates:        make(map[string]map[string]annotations.Match),
		pendingAnnotations: make(map[string]map[string]annotationUpdate),
	}
}

// RestoreState restores matches from a single-target caller.
func (r *ResourceReconciler) RestoreState(allMatches map[string]string) []event.GenericEvent {
	matches := make(map[string][]annotations.Match, len(allMatches))
	for key, node := range allMatches {
		matches[key] = []annotations.Match{{Name: node}}
	}

	return r.RestoreMatches(matches)
}

// RestoreMatches restores all nodes that an earlier run saved in node annotations.
// It keeps only the matches of the enabled policies of this reconciler, and returns one
// event for each of them. The caller sends the events to the controller, so that each
// restored resource is reconciled once after the cache syncs. A resource that was
// deleted while the monitor was stopped produces no delete event, and this reconcile is
// what publishes its healthy event.
func (r *ResourceReconciler) RestoreMatches(allMatches map[string][]annotations.Match) []event.GenericEvent {
	r.matchStatesMu.Lock()
	defer r.matchStatesMu.Unlock()

	var events []event.GenericEvent

	for stateKey, nodes := range allMatches {
		obj, ok := r.objectForStateKey(stateKey)
		if !ok {
			continue
		}

		restored := make(map[string]annotations.Match, len(nodes))
		for _, match := range nodes {
			// An interrupted publish may need replay even if a match was also saved.
			if restored[match.Name].PendingOn == "" || match.PendingOn != "" {
				restored[match.Name] = match
			}
		}

		r.matchStates[stateKey] = restored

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

func (r *ResourceReconciler) matchedNodes(stateKey string) map[string]annotations.Match {
	r.matchStatesMu.RLock()
	defer r.matchStatesMu.RUnlock()

	return maps.Clone(r.matchStates[stateKey])
}

func (r *ResourceReconciler) rememberMatch(key string, node annotations.Match) {
	r.matchStatesMu.Lock()
	defer r.matchStatesMu.Unlock()

	if r.matchStates[key] == nil {
		r.matchStates[key] = make(map[string]annotations.Match)
	}

	r.matchStates[key][node.Name] = node
}

func (r *ResourceReconciler) forgetMatch(key, node string) {
	r.matchStatesMu.Lock()
	defer r.matchStatesMu.Unlock()

	delete(r.matchStates[key], node)

	if len(r.matchStates[key]) == 0 {
		delete(r.matchStates, key)
	}

	r.clearPendingLocked(key, node)
}

func (r *ResourceReconciler) clearPendingLocked(key, node string) {
	delete(r.pendingAnnotations[key], node)

	if len(r.pendingAnnotations[key]) == 0 {
		delete(r.pendingAnnotations, key)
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
		if r.gvk.Group == "" && r.gvk.Kind == "Node" {
			// A ConfigMap intent outlives the Node. Remove it before forgetting the UID.
			if err := r.forgetDeletedNode(ctx, stateKey, req.Name); err != nil {
				retryErr = errors.Join(retryErr, err)

				continue
			}
		}

		retryErr = errors.Join(retryErr, r.retryAnnotations(ctx, stateKey))
		err := r.releaseMatches(ctx, &p, obj, r.matchedNodes(stateKey), "")
		retryErr = errors.Join(retryErr, err)
	}

	return retryErr
}

func (r *ResourceReconciler) forgetDeletedNode(ctx context.Context, key, name string) error {
	r.matchStatesMu.RLock()
	node := r.matchStates[key][name]

	if node.PendingOn == "" {
		node = r.pendingAnnotations[key][name].target
	}

	r.matchStatesMu.RUnlock()

	if err := r.annotationMgr.FinishMove(ctx, key, node); err != nil {
		return err
	}

	r.forgetMatch(key, name)

	return nil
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

	if r.KeepInitialNode && len(nodes) != 0 {
		return r.reassertPendingFault(ctx, p, obj, stateKey, nodes)
	}

	// Keep the source until the replacement write and annotation both succeed.
	if r.pendingReplacement(stateKey, nodeName) {
		return nil
	}

	if err := r.ensureMatch(ctx, p, obj, nodeName, nodes); err != nil {
		return err
	}

	if p.RecoveryPredicate != nil {
		return nil
	}

	delete(nodes, nodeName)

	return r.releaseMatches(ctx, p, obj, nodes, nodeName)
}

// A continuing database match cannot move to another node. Only reassert
// the original fault if a clear on the same Node UID lost its reply.
func (r *ResourceReconciler) reassertPendingFault(
	ctx context.Context, p *config.Policy, obj *unstructured.Unstructured, key string, nodes map[string]annotations.Match,
) error {
	if len(nodes) != 1 {
		return nil
	}

	// The association can change while the original node awaits a clear reply.
	for name, current := range nodes {
		if current.PendingOn != name || r.pendingReplacement(key, name) {
			continue
		}

		live, err := r.annotationMgr.SameTarget(ctx, current)
		if err != nil || !live {
			return err
		}

		return r.reconcileMove(ctx, p, obj, current, nodes)
	}

	return nil
}

func (r *ResourceReconciler) ensureMatch(
	ctx context.Context, p *config.Policy, obj *unstructured.Unstructured, name string, nodes map[string]annotations.Match,
) error {
	key := r.getStateKey(p, obj)
	current, found := nodes[name]
	// RestoreState also serves callers with only the legacy node name.
	if found && current.UID == "" && len(nodes) == 1 {
		return nil
	}

	info := r.resourceInfo(obj)

	target := annotations.Match{Name: name, UID: obj.GetUID()}
	// A Node predicate belongs to the object that the informer observed.
	// For an association, bind even the first report to the live Node.
	if !r.isTargetNode(obj, name) {
		live, err := r.annotationMgr.LiveTarget(ctx, name)
		if err != nil {
			return err
		}

		target.UID = live.UID
	}

	if len(nodes) == 0 && !r.annotationMgr.RecoveryEnabled() {
		info.TargetNodeUID = string(target.UID)
		return r.handleUnhealthyTransition(ctx, p, target, key, info)
	}

	return r.reconcileMove(ctx, p, obj, target, nodes)
}

func (r *ResourceReconciler) isTargetNode(obj *unstructured.Unstructured, name string) bool {
	return r.gvk.Group == "" && r.gvk.Kind == "Node" && name == obj.GetName()
}

func (r *ResourceReconciler) reconcileMove(
	ctx context.Context, p *config.Policy, obj *unstructured.Unstructured,
	target annotations.Match, nodes map[string]annotations.Match,
) error {
	key := r.getStateKey(p, obj)

	current, found := nodes[target.Name]
	if found && current.UID != target.UID {
		if err := r.annotationMgr.FinishMove(ctx, key, current); err != nil {
			return err
		}

		r.forgetMatch(key, target.Name)

		found = false
	}

	// A successful earlier publish only counts for the same live Node.
	if found {
		if current.PendingOn == "" {
			return nil
		}

		target = current
	} else {
		prepared, err := r.annotationMgr.PrepareMove(ctx, key, target, nodes)
		if err != nil {
			return fmt.Errorf("record move to %s: %w", target.Name, err)
		}

		target = prepared
		r.rememberMatch(key, target)
	}

	info := r.resourceInfo(obj)
	info.TargetNodeUID = string(target.UID)

	return r.handleUnhealthyTransition(ctx, p, target, key, info)
}

func (r *ResourceReconciler) handlePredicateCleared(
	ctx context.Context,
	p *config.Policy,
	obj *unstructured.Unstructured,
	nodes map[string]annotations.Match,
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

	return r.releaseMatches(ctx, p, obj, nodes, "")
}

func (r *ResourceReconciler) releaseMatches(
	ctx context.Context,
	p *config.Policy,
	obj *unstructured.Unstructured,
	nodes map[string]annotations.Match,
	replacement string,
) error {
	if len(nodes) == 0 {
		return nil
	}

	key := r.getStateKey(p, obj)

	var guard annotations.Match
	if replacement != "" {
		guard = r.matchedNodes(key)[replacement]
		if guard.UID == "" || guard.PendingOn != "" {
			return fmt.Errorf("unconfirmed replacement %s: %w", replacement, annotations.ErrTargetChanged)
		}
	}

	var retryErr, rejectedErr error

	for _, node := range nodes {
		err := r.handleHealthyTransition(ctx, p, node, guard, key, r.resourceInfo(obj))
		if err == nil {
			continue
		}

		if errors.Is(err, healthpub.ErrPublishRejected) {
			rejectedErr = errors.Join(rejectedErr, err)
			continue
		}

		retryErr = errors.Join(retryErr, err)
	}

	if retryErr != nil {
		return retryErr
	}

	return rejectedErr
}

func (r *ResourceReconciler) handleUnhealthyTransition(
	ctx context.Context, p *config.Policy, target annotations.Match, stateKey string, resourceInfo *config.ResourceInfo,
) error {
	if err := r.publisher.PublishHealthEvent(ctx, p, target.Name, false, resourceInfo); err != nil {
		if !rejectedForGood(err, p, target.Name, "unhealthy") || target.PendingOn != "" {
			return fmt.Errorf("failed to publish unhealthy event: %w", err)
		}
	}

	r.rememberMatch(stateKey, target)
	metrics.PolicyMatches.WithLabelValues(p.Name, target.Name, r.gvk.Kind).Inc()

	return r.saveAnnotation(ctx, stateKey, target.Name, annotationUpdate{matched: true, target: target})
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
	ctx context.Context, p *config.Policy, node, guard annotations.Match, key string, info *config.ResourceInfo,
) error {
	if node.UID != "" {
		prepared, err := r.prepareClear(ctx, key, node)
		if err != nil || prepared.Name == "" {
			return err
		}

		node = prepared
		info.TargetNodeUID = string(node.UID)
	}

	// Preparing a clear can involve several API writes. Recheck the destination
	// after those writes, immediately before each source recovery.
	if guard.Name != "" {
		live, err := r.annotationMgr.SameTarget(ctx, guard)
		if err != nil {
			return fmt.Errorf("verify replacement: %w", err)
		}

		if !live {
			return fmt.Errorf("replacement %s: %w", guard.Name, annotations.ErrTargetChanged)
		}
	}

	if err := r.publisher.PublishHealthEvent(ctx, p, node.Name, true, info); err != nil {
		if !rejectedForGood(err, p, node.Name, "healthy") || node.UID != "" {
			return fmt.Errorf("failed to publish healthy event: %w", err)
		}
	}

	r.forgetMatch(key, node.Name)

	return r.saveAnnotation(ctx, key, node.Name, annotationUpdate{target: node})
}

// A clear can land even when its reply never arrives. Until the monitor
// confirms it, a rematch must reassert the fault before clearing another node.
func (r *ResourceReconciler) prepareClear(
	ctx context.Context, key string, node annotations.Match,
) (annotations.Match, error) {
	live, err := r.annotationMgr.SameTarget(ctx, node)
	if err != nil {
		return annotations.Match{}, err
	}

	if !live {
		if err := r.annotationMgr.FinishMove(ctx, key, node); err != nil {
			return annotations.Match{}, err
		}

		r.forgetMatch(key, node.Name)

		return annotations.Match{}, nil
	}

	if node.PendingOn == "" {
		node, err = r.annotationMgr.PrepareMove(ctx, key, node, r.matchedNodes(key))
		if err != nil {
			return annotations.Match{}, fmt.Errorf("record recovery on %s: %w", node.Name, err)
		}
	}

	// The durable intent now supersedes any failed annotation add. Its retry
	// must not confirm a fault after a clear whose reply was lost.
	r.matchStatesMu.Lock()
	r.clearPendingLocked(key, node.Name)
	r.matchStates[key][node.Name] = node
	r.matchStatesMu.Unlock()

	return node, nil
}

func (r *ResourceReconciler) pendingReplacement(key, name string) bool {
	r.matchStatesMu.RLock()
	defer r.matchStatesMu.RUnlock()

	return r.pendingAnnotations[key][name].matched
}

func (r *ResourceReconciler) saveAnnotation(ctx context.Context, key, name string, update annotationUpdate) error {
	node := update.target

	var err error
	if update.matched {
		err = r.annotationMgr.AddMatchForUID(ctx, name, key, name, node.UID)
	} else {
		err = r.annotationMgr.RemoveMatchForUID(ctx, name, key, node.UID)
	}

	gone := node.UID != "" && annotations.TargetGone(err)
	if gone || err == nil {
		if finishErr := r.annotationMgr.FinishMove(ctx, key, node); finishErr != nil {
			err = finishErr
		} else if gone {
			r.forgetMatch(key, name)
			return err
		} else if update.matched {
			node.PendingOn = ""
			r.rememberMatch(key, node)
		}
	}

	return r.recordAnnotationResult(key, name, update, err)
}

func (r *ResourceReconciler) recordAnnotationResult(key, name string, update annotationUpdate, err error) error {
	r.matchStatesMu.Lock()
	defer r.matchStatesMu.Unlock()

	if err != nil {
		if r.pendingAnnotations[key] == nil {
			r.pendingAnnotations[key] = make(map[string]annotationUpdate)
		}

		r.pendingAnnotations[key][name] = update

		return fmt.Errorf("failed to persist policy match on node %s: %w", name, err)
	}

	r.clearPendingLocked(key, name)

	return nil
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
