// Copyright (c) 2026, NVIDIA CORPORATION.  All rights reserved.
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
	"slices"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/nvidia/nvsentinel/commons/pkg/healthpub"
	"github.com/nvidia/nvsentinel/health-monitors/slurm-drain-monitor/pkg/metrics"
	"github.com/nvidia/nvsentinel/health-monitors/slurm-drain-monitor/pkg/parser"
)

const (
	// ConditionTypeDrain is the pod condition type set by slurm-operator for Slurm DRAIN state.
	ConditionTypeDrain = "SlurmNodeStateDrain"
	// OperatorReasonPrefix is the prefix used by slurm-operator for its own drain reasons.
	// Reasons not starting with this are treated as external.
	OperatorReasonPrefix = "slurm-operator:"

	// heldDrainRecheckInterval is the time between two checks of the quarantine that holds a drain. No pod event
	// tells the monitor that an operator released the node.
	heldDrainRecheckInterval = 30 * time.Second
)

// DrainEventPublisher publishes drain health events (interface for testing).
type DrainEventPublisher interface {
	PublishDrainEvents(
		ctx context.Context, reasons []parser.MatchedReason, nodeName string,
		isHealthy bool, podNamespace, podName string,
	) error
}

// podState tracks the last-published state for a pod.
type podState struct {
	message  string
	reasons  []parser.MatchedReason
	nodeName string
	podUID   types.UID
	// held is true while the drain has no live evidence, but the node stays quarantined for it.
	held bool
	// earlier holds the reasons of older pods with the same name on the node, while the node stays quarantined for them.
	earlier []parser.MatchedReason
}

// isLiveOn reports whether the pod carries the drain in the state.
func (s podState) isLiveOn(pod *corev1.Pod) bool {
	return !s.held && s.podUID == pod.UID
}

// clearedBy reports whether the pod, which has no matching external drain, shows that the drain in the state is
// resolved. NVSentinel drains the node after it quarantines it: the drain deletes the pod, the preStop hook of the pod
// rewrites the reason to an operator reason, and the NodeSet creates a new pod. None of these repairs the node.
func (s podState) clearedBy(pod *corev1.Pod) bool {
	return s.isLiveOn(pod) && pod.DeletionTimestamp == nil && !hasOperatorDrain(pod)
}

// drainKey identifies a reported drain. A NodeSet can create a replacement pod with the same name on a different node,
// and each node then has its own drain.
type drainKey struct {
	pod  string
	node string
}

// DrainReconciler reconciles NodeSet pods and publishes health events for external Slurm drains.
type DrainReconciler struct {
	client.Client
	// nodeReader reads Nodes from the API server, so the monitor does not cache every Node of the cluster.
	nodeReader client.Reader
	parser     *parser.Parser
	publisher  DrainEventPublisher
	// matchStates holds the last published state of each drain (for dedup and healthy transition).
	// Concurrency safety: controller-runtime's work queue deduplicates by key, so concurrent
	// reconciles for the same pod key do not occur regardless of MaxConcurrentReconciles.
	matchStates map[drainKey]podState
	mu          sync.RWMutex
}

// NewDrainReconciler creates a DrainReconciler.
func NewDrainReconciler(
	c client.Client, nodeReader client.Reader, pr *parser.Parser, pub DrainEventPublisher,
) *DrainReconciler {
	return &DrainReconciler{
		Client:      c,
		nodeReader:  nodeReader,
		parser:      pr,
		publisher:   pub,
		matchStates: make(map[drainKey]podState),
	}
}

func podKey(namespace, name string) string {
	if namespace == "" {
		return name
	}

	return namespace + "/" + name
}

// Reconcile processes a pod: detects external drain from conditions, parses reason, publishes events.
func (r *DrainReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	pod := &corev1.Pod{}

	if err := r.Get(ctx, req.NamespacedName, pod); err != nil {
		if client.IgnoreNotFound(err) == nil {
			return r.clearLostDrains(ctx, req, "")
		}

		metrics.ReconciliationErrors.WithLabelValues("get_pod_error").Inc()

		return ctrl.Result{}, fmt.Errorf("failed to get pod: %w", err)
	}

	result, err := r.handlePod(ctx, podKey(req.Namespace, req.Name), pod)
	lostResult, lostErr := r.clearLostDrains(ctx, req, pod.Spec.NodeName)

	if err := errors.Join(err, lostErr); err != nil {
		return ctrl.Result{}, err
	}

	return ctrl.Result{RequeueAfter: max(result.RequeueAfter, lostResult.RequeueAfter)}, nil
}

func (r *DrainReconciler) handlePod(ctx context.Context, key string, pod *corev1.Pod) (ctrl.Result, error) {
	externalMessage := r.getExternalDrainMessage(pod)
	// A pod that is not scheduled has no Slurm node to drain.
	if externalMessage == "" || pod.Spec.NodeName == "" {
		return r.handleNoExternalDrain(ctx, key, pod)
	}

	return r.handleExternalDrain(ctx, key, externalMessage, pod)
}

func (r *DrainReconciler) getExternalDrainMessage(pod *corev1.Pod) string {
	msg := drainMessage(pod)
	if strings.HasPrefix(msg, OperatorReasonPrefix) {
		return ""
	}

	return msg
}

// hasOperatorDrain reports whether slurm-operator owns the current drain of the pod.
func hasOperatorDrain(pod *corev1.Pod) bool {
	return strings.HasPrefix(drainMessage(pod), OperatorReasonPrefix)
}

// drainMessage returns the reason of the current Slurm drain, or "" when the pod is not drained.
func drainMessage(pod *corev1.Pod) string {
	drainCond, hasDrain := findDrainCondition(pod)
	if !hasDrain || drainCond.Status != corev1.ConditionTrue {
		return ""
	}

	return strings.TrimSpace(drainCond.Message)
}

func (r *DrainReconciler) handleNoExternalDrain(
	ctx context.Context, key string, pod *corev1.Pod,
) (ctrl.Result, error) {
	prev, wasMatched := r.state(key, pod.Spec.NodeName)
	if !wasMatched {
		return ctrl.Result{}, nil
	}

	held, err := r.endDrain(ctx, key, prev, prev.clearedBy(pod), pod.Namespace, pod.Name)

	return recheckIfHeld(held), err
}

func (r *DrainReconciler) handleExternalDrain(
	ctx context.Context, key, externalMessage string, pod *corev1.Pod,
) (ctrl.Result, error) {
	nodeName, podNamespace, podName := pod.Spec.NodeName, pod.Namespace, pod.Name

	prev, wasMatched := r.state(key, nodeName)
	if wasMatched && prev.message == externalMessage {
		reported, err := r.alreadyReported(ctx, key, prev, pod)
		if err != nil {
			return ctrl.Result{}, err
		}

		if reported {
			return r.endEarlierDrains(ctx, key, pod)
		}
	}

	reasons := r.parser.Parse(externalMessage)
	if len(reasons) == 0 {
		// Message changed but no patterns match — if previously matched, transition to healthy.
		return r.handleNoExternalDrain(ctx, key, pod)
	}

	// If previously matched, end the old drain first to give the downstream pipeline a clean transition before new
	// unhealthy events. The quarantine can still hold the drain of an older pod.
	var earlier []parser.MatchedReason

	if wasMatched {
		var err error
		if earlier, err = r.endDrain(ctx, key, prev, prev.isLiveOn(pod), podNamespace, podName); err != nil {
			return ctrl.Result{}, err
		}
	}

	for _, reason := range reasons {
		metrics.ParseMatches.WithLabelValues(reason.PatternName).Inc()
		metrics.ExternalDrainsDetected.WithLabelValues(reason.PatternName).Inc()
	}

	if err := publishOutcome(r.publisher.PublishDrainEvents(ctx, reasons, nodeName, false, podNamespace, podName),
		"drain events", key, nodeName); err != nil {
		return ctrl.Result{}, err
	}

	r.setState(key, podState{
		message:  externalMessage,
		reasons:  reasons,
		nodeName: nodeName,
		podUID:   pod.UID,
		earlier:  earlier,
	})
	slog.Info("Published unhealthy events for external drain", "pod", key, "node", nodeName, "message", externalMessage)

	return recheckIfHeld(earlier), nil
}

// alreadyReported reports whether the drain in the state is still the drain of the pod. When the reason comes back
// after the monitor lost sight of it, for example on a new pod with the same name, the node must still be quarantined
// for it. Otherwise an operator released the node, and the drain is a new fault.
func (r *DrainReconciler) alreadyReported(
	ctx context.Context, key string, prev podState, pod *corev1.Pod,
) (bool, error) {
	if prev.isLiveOn(pod) {
		return true, nil
	}

	quarantined, err := r.checkQuarantine(ctx, key, prev.nodeName, prev.reasons)
	if err != nil || !quarantined {
		return false, err
	}

	prev.held = false
	prev.podUID = pod.UID
	r.setState(key, prev)

	return true, nil
}

// endEarlierDrains publishes healthy for the drains of older pods after the release of the node. The drain that the pod
// carries stays reported.
func (r *DrainReconciler) endEarlierDrains(ctx context.Context, key string, pod *corev1.Pod) (ctrl.Result, error) {
	current, _ := r.state(key, pod.Spec.NodeName)
	if len(current.earlier) == 0 {
		return ctrl.Result{}, nil
	}

	quarantined, err := r.checkQuarantine(ctx, key, current.nodeName, current.earlier)
	if err != nil {
		return ctrl.Result{}, err
	}

	if quarantined {
		return recheckIfHeld(current.earlier), nil
	}

	ended := withoutChecks(current.earlier, current.reasons)
	if err := r.publishHealthy(ctx, key, current.nodeName, ended, pod.Namespace, pod.Name); err != nil {
		return ctrl.Result{}, err
	}

	current.earlier = nil
	r.setState(key, current)

	return ctrl.Result{}, nil
}

// clearLostDrains handles the drains that the pod had on nodes where it no longer runs. currentNode is empty when the
// pod does not exist.
func (r *DrainReconciler) clearLostDrains(
	ctx context.Context, req ctrl.Request, currentNode string,
) (ctrl.Result, error) {
	key := podKey(req.Namespace, req.Name)

	var (
		result ctrl.Result
		errs   []error
	)

	for _, lost := range r.statesOnOtherNodes(key, currentNode) {
		held, err := r.endDrain(ctx, key, lost, false, req.Namespace, req.Name)
		errs = append(errs, err)
		result.RequeueAfter = max(result.RequeueAfter, recheckIfHeld(held).RequeueAfter)
	}

	if err := errors.Join(errs...); err != nil {
		return ctrl.Result{}, err
	}

	return result, nil
}

// endDrain publishes healthy for the drain in the state and removes it, unless the node is quarantined for it. In that
// case the drain that NVSentinel runs is the likely cause, and a healthy event returns the node to service without a
// repair. The state then stays until the node is released. resolved is true when the pod that carried the drain shows
// that it is gone: the quarantine then holds only the drains of older pods. endDrain returns the held reasons.
func (r *DrainReconciler) endDrain(
	ctx context.Context, key string, prev podState, resolved bool, podNamespace, podName string,
) ([]parser.MatchedReason, error) {
	all := slices.Concat(prev.earlier, withoutChecks(prev.reasons, prev.earlier))

	held := all
	if resolved {
		held = prev.earlier
	}

	if len(held) > 0 {
		quarantined, err := r.checkQuarantine(ctx, key, prev.nodeName, held)
		if err != nil {
			return nil, err
		}

		if !quarantined {
			held = nil
		}
	}

	if err := r.publishHealthy(
		ctx, key, prev.nodeName, withoutChecks(all, held), podNamespace, podName,
	); err != nil {
		return nil, err
	}

	switch {
	case len(held) == 0:
		r.clearState(key, prev.nodeName)
	case resolved:
		r.setState(key, podState{reasons: held, nodeName: prev.nodeName, held: true})
	case !prev.held:
		prev.held = true
		r.setState(key, prev)
		slog.Info("Node is quarantined for this drain, not publishing a healthy event", "pod", key, "node", prev.nodeName)
	}

	return held, nil
}

// withoutChecks returns the reasons whose check is not in other. fault-quarantine keeps one fault for each check of a
// pod, so a healthy event for a check ends all the drains with that check.
func withoutChecks(reasons, other []parser.MatchedReason) []parser.MatchedReason {
	return slices.DeleteFunc(slices.Clone(reasons), func(reason parser.MatchedReason) bool {
		return slices.ContainsFunc(other, func(o parser.MatchedReason) bool {
			return o.CheckName == reason.CheckName && o.ComponentClass == reason.ComponentClass
		})
	})
}

// recheckIfHeld requeues the pod while the quarantine holds a drain, because the release of a node is not a pod event.
func recheckIfHeld(held []parser.MatchedReason) ctrl.Result {
	if len(held) == 0 {
		return ctrl.Result{}
	}

	return ctrl.Result{RequeueAfter: heldDrainRecheckInterval}
}

func (r *DrainReconciler) checkQuarantine(
	ctx context.Context, key, nodeName string, reasons []parser.MatchedReason,
) (bool, error) {
	quarantined, err := r.quarantineHoldsDrain(ctx, nodeName, key, reasons)
	if err != nil {
		metrics.ReconciliationErrors.WithLabelValues("check_quarantine_error").Inc()
	}

	return quarantined, err
}

func (r *DrainReconciler) publishHealthy(
	ctx context.Context, key, nodeName string, reasons []parser.MatchedReason, podNamespace, podName string,
) error {
	if len(reasons) == 0 {
		return nil
	}

	if err := publishOutcome(r.publisher.PublishDrainEvents(ctx, reasons, nodeName, true, podNamespace, podName),
		"healthy events", key, nodeName); err != nil {
		return err
	}

	slog.Info("Published healthy event, drain cleared", "pod", key, "node", nodeName)

	return nil
}

func (r *DrainReconciler) state(key, nodeName string) (podState, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	s, ok := r.matchStates[drainKey{pod: key, node: nodeName}]

	return s, ok
}

func (r *DrainReconciler) statesOnOtherNodes(key, currentNode string) []podState {
	r.mu.RLock()
	defer r.mu.RUnlock()

	var states []podState

	for k, s := range r.matchStates {
		if k.pod == key && k.node != currentNode {
			states = append(states, s)
		}
	}

	return states
}

func (r *DrainReconciler) setState(key string, s podState) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.matchStates[drainKey{pod: key, node: s.nodeName}] = s
}

func (r *DrainReconciler) clearState(key, nodeName string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	delete(r.matchStates, drainKey{pod: key, node: nodeName})
}

// findDrainCondition returns the condition with type SlurmNodeStateDrain and true if found.
func findDrainCondition(pod *corev1.Pod) (corev1.PodCondition, bool) {
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.PodConditionType(ConditionTypeDrain) {
			return c, true
		}
	}

	return corev1.PodCondition{}, false
}

// publishOutcome turns a publish result into the reconciler's: nil when the
// events went out, and nil too when the platform connector refused them for
// good, since a requeue would get the same answer (the rejection is counted
// and logged and the caller carries on as if published); any other failure is
// counted and logged and returned, so the request is requeued.
func publishOutcome(err error, what, key, nodeName string) error {
	if err == nil {
		return nil
	}

	if errors.Is(err, healthpub.ErrPublishRejected) {
		metrics.HealthEventsPublishErrors.WithLabelValues("rejected").Inc()
		slog.Error("Platform connector rejected the events for good; not retrying them",
			"events", what, "pod", key, "node", nodeName, "error", err)

		return nil
	}

	metrics.HealthEventsPublishErrors.WithLabelValues("grpc_error").Inc()
	slog.Error("Failed to publish "+what, "pod", key, "node", nodeName, "error", err)

	return fmt.Errorf("failed to publish %s for pod %s: %w", what, key, err)
}
