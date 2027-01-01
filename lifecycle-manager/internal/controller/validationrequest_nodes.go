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
	"log/slog"
	"slices"
	"sort"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	annotationutil "github.com/nvidia/nvsentinel/commons/pkg/annotation"
	"github.com/nvidia/nvsentinel/commons/pkg/kubeclient"
	"github.com/nvidia/nvsentinel/commons/pkg/labels"
	"github.com/nvidia/nvsentinel/lifecycle-manager/api/v1alpha1"
)

const uncordonReasonValidationSucceeded = "ValidationSucceeded"

// conditionTypeReleaseBlocked is set on a ValidationRequest whose test groups all succeeded but whose nodes were not
// released, because at least one node no longer satisfied the readiness criteria when the request completed.
const conditionTypeReleaseBlocked = "ReleaseBlocked"

// readinessViolation names a node and the first readiness criterion it failed at release.
type readinessViolation struct {
	node      string
	criterion string
}

// readinessViolations lists the nodes of a completing request that no longer satisfy the readiness criteria.
type readinessViolations []readinessViolation

func (v readinessViolations) message() string {
	parts := make([]string, 0, len(v))

	for _, violation := range v {
		parts = append(parts, fmt.Sprintf("node %q failed readiness criterion %q", violation.node, violation.criterion))
	}

	return strings.Join(parts, "; ")
}

// validationStateLabelKey is a node label that mirrors the validation-session and
// active-validation-request annotations
const validationStateLabelKey = "nvsentinel.nvidia.com/validation-state"

type validationStateLabelValue string

const (
	validatingLabelValue        validationStateLabelValue = "validating"
	validationPendingLabelValue validationStateLabelValue = "validation-pending"
	validationFailedLabelValue  validationStateLabelValue = "validation-failed"
)

func reconcileValidationStateLabel(node *corev1.Node) (bool, error) {
	entries, err := annotationutil.ParseValidationSession(node.Annotations[annotationutil.ValidationSessionKey])
	if err != nil {
		return false, err
	}

	newValue := deriveValidationStateLabel(node.Annotations[annotationActiveValidationRequest], entries)

	current, exists := node.Labels[validationStateLabelKey]

	if len(newValue) == 0 {
		if !exists {
			return false, nil
		}

		delete(node.Labels, validationStateLabelKey)

		return true, nil
	}

	if exists && current == string(newValue) {
		return false, nil
	}

	if node.Labels == nil {
		node.Labels = make(map[string]string)
	}

	node.Labels[validationStateLabelKey] = string(newValue)

	return true, nil
}

func deriveValidationStateLabel(activeValidationRequest string,
	entries []annotationutil.ValidationSessionEntry) validationStateLabelValue {
	if len(entries) == 0 {
		return ""
	}

	if len(activeValidationRequest) != 0 {
		return validatingLabelValue
	}

	for _, e := range entries {
		if !e.Failed {
			return validationPendingLabelValue
		}
	}

	return validationFailedLabelValue
}

func (r *ValidationRequestReconciler) addToSessionAndCheckEligibility(ctx context.Context, ns v1alpha1.NodeSpec,
	validationRequest *v1alpha1.ValidationRequest, criteria []v1alpha1.CriteriaSpec,
	resolvedTests []string) (exists bool, ready bool, err error) {
	var node corev1.Node
	if err := r.Get(ctx, client.ObjectKey{Name: ns.Name}, &node); err != nil {
		if apierrors.IsNotFound(err) {
			return false, false, nil
		}

		return false, false, fmt.Errorf("get node %q: %w", ns.Name, err)
	}

	if err := r.updateValidationSession(ctx, ns.Name, validationRequest, resolvedTests); err != nil {
		return true, false, fmt.Errorf("ensure session on node %q: %w", ns.Name, err)
	}

	activeValidationRequest := node.Annotations[annotationActiveValidationRequest]
	if len(activeValidationRequest) != 0 && activeValidationRequest != validationRequest.Name {
		slog.InfoContext(ctx, "Node claimed by another validation request, waiting", "node", ns.Name,
			"activeValidationRequest", activeValidationRequest)

		return true, false, nil
	}

	failedCriteria, err := evaluateCriteria(ctx, r.Client, &node, criteria, r.ReadinessPrograms,
		r.ResourceSliceWatch.Enabled)
	if err != nil {
		slog.ErrorContext(ctx, "Failed to check node readiness", "node", ns.Name, "error", err)
		return true, false, fmt.Errorf("failed to check node readiness: %w", err)
	}

	if len(failedCriteria) != 0 {
		slog.InfoContext(ctx, "Node not ready, waiting", "node", ns.Name, "criterion", failedCriteria)
		return true, false, nil
	}

	return true, true, nil
}

func (r *ValidationRequestReconciler) updateValidationSession(ctx context.Context, nodeName string,
	vr *v1alpha1.ValidationRequest, tests []string) error {
	// acceptHandoff owns registration for recovery requests. A Pending replay
	// must not recreate a session that v1.38 already released.
	if vr.Annotations[annotationutil.RecoveryKey] != "" {
		return nil
	}

	return r.patchNodeWithRetry(ctx, nodeName, func(node *corev1.Node) (bool, error) {
		return registerSession(node, vr.Name, tests)
	})
}

func registerSession(node *corev1.Node, validationRequestName string, tests []string) (bool, error) {
	entries, err := annotationutil.ParseValidationSession(node.Annotations[annotationutil.ValidationSessionKey])
	if err != nil {
		return false, err
	}

	for _, e := range entries {
		if e.Name == validationRequestName {
			return false, nil
		}
	}

	entries = append(entries, annotationutil.ValidationSessionEntry{Name: validationRequestName, Tests: tests})

	// A new session takes responsibility for the snapshot, including after
	// an earlier success delegated cleanup to the Node watch.
	if err := annotationutil.SetLabelCleanup(node.Annotations, false); err != nil {
		return false, err
	}

	if node.Annotations == nil {
		node.Annotations = make(map[string]string)
	}

	annotation, err := annotationutil.MarshalValidationSession(entries)
	if err != nil {
		return false, err
	}

	node.Annotations[annotationutil.ValidationSessionKey] = annotation

	return true, nil
}

// releaseNodesFromSuccessfulRequest removes the request from the session of every node and releases the scheduling
// gate of each node whose session becomes empty. Every node of the request is evaluated against the readiness criteria
// before any node is released, and each node is evaluated again on the Node that the patch attempt re-read. A fault
// recorded between that read and the write makes the patch conflict, and the retry re-reads and re-evaluates the node.
// The nodes that fail a criterion are returned; no node is released from the first of them on.
func (r *ValidationRequestReconciler) releaseNodesFromSuccessfulRequest(ctx context.Context,
	validationRequest *v1alpha1.ValidationRequest, supersedeTests []string) (readinessViolations, error) {
	violations, err := r.checkNodesReadyForRelease(ctx, validationRequest)
	if err != nil || len(violations) > 0 {
		return violations, err
	}

	for _, ns := range validationRequest.Spec.Nodes {
		var violation *readinessViolation

		err := r.patchNodeWithRetry(ctx, ns.Name, func(node *corev1.Node) (bool, error) {
			criterion, err := r.evaluateHandoffReadiness(ctx, node)
			if err != nil {
				return false, fmt.Errorf("check readiness of node %q: %w", node.Name, err)
			}

			if len(criterion) != 0 {
				violation = &readinessViolation{node: node.Name, criterion: criterion}

				return false, nil
			}

			tests := testsForRelease(node, validationRequest, supersedeTests)

			return releaseNodeFromSession(node, validationRequest.Name, tests, r.releaseGate())
		})
		if err != nil {
			return nil, fmt.Errorf("release node %q from successful request: %w", ns.Name, err)
		}

		if violation != nil {
			return readinessViolations{*violation}, nil
		}
	}

	return nil, nil
}

// checkNodesReadyForRelease evaluates the readiness criteria against the live Node of every node of the request and
// returns the nodes that fail a criterion. A deleted node is skipped.
func (r *ValidationRequestReconciler) checkNodesReadyForRelease(ctx context.Context,
	validationRequest *v1alpha1.ValidationRequest) (readinessViolations, error) {
	var violations readinessViolations

	for _, ns := range validationRequest.Spec.Nodes {
		var node corev1.Node
		if err := r.APIReader.Get(ctx, client.ObjectKey{Name: ns.Name}, &node); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}

			return nil, fmt.Errorf("get node %q before validation release: %w", ns.Name, err)
		}

		criterion, err := r.evaluateHandoffReadiness(ctx, &node)
		if err != nil {
			return nil, fmt.Errorf("check readiness of node %q: %w", ns.Name, err)
		}

		if len(criterion) != 0 {
			violations = append(violations, readinessViolation{node: ns.Name, criterion: criterion})
		}
	}

	return violations, nil
}

// releaseNodesFromDeletedRequest removes the deleted request from the session of every node. A node whose session
// becomes empty is released only when it satisfies the readiness criteria; otherwise its scheduling gate is retained.
func (r *ValidationRequestReconciler) releaseNodesFromDeletedRequest(ctx context.Context,
	validationRequest *v1alpha1.ValidationRequest) error {
	for _, ns := range validationRequest.Spec.Nodes {
		retainedCriterion := ""

		err := r.patchNodeWithRetry(ctx, ns.Name, func(node *corev1.Node) (bool, error) {
			schedulingGate, criterion, err := r.schedulingGateForRelease(ctx, node, validationRequest.Name)
			if err != nil {
				return false, err
			}

			retainedCriterion = criterion

			return r.releaseDeleted(ctx, node, validationRequest, schedulingGate)
		})
		if err != nil {
			return fmt.Errorf("remove deleted request %q from node %q: %w", validationRequest.Name, ns.Name, err)
		}

		if len(retainedCriterion) != 0 {
			slog.WarnContext(ctx, "Deleted a validation request from a node that fails readiness; "+
				"scheduling gate retained", "validationRequest", validationRequest.Name, "node", ns.Name,
				"criterion", retainedCriterion)
		}
	}

	return nil
}

func (r *ValidationRequestReconciler) releaseDeleted(ctx context.Context, node *corev1.Node,
	vr *v1alpha1.ValidationRequest, gate *v1alpha1.SchedulingGateConfig) (bool, error) {
	retired, err := r.retireDeletedIdentity(ctx, node, vr)
	if err != nil {
		return false, err
	}

	// Canceling a failure retires its identity but cannot authorize later label cleanup.
	deferred := vr.Status.Phase == v1alpha1.PhaseSucceeded &&
		(retired || (deferRelease(node) && registeredRequest(node, vr.Name) != nil))

	changed, err := releaseNodeFromSession(node, vr.Name, nil, gate)
	if err == nil && deferred {
		err = deferLabelCleanup(node)
	}

	return changed || retired, err
}

func deferLabelCleanup(node *corev1.Node) error {
	if node.Annotations[annotationutil.ValidationSessionKey] != "" {
		return nil
	}

	return annotationutil.SetLabelCleanup(node.Annotations, true)
}

// Return a gate only if the node is ready. A criterion that fails to
// evaluate retains the gate, but does not prevent request deletion.
func (r *ValidationRequestReconciler) schedulingGateForRelease(ctx context.Context, node *corev1.Node,
	validationRequestName string) (*v1alpha1.SchedulingGateConfig, string, error) {
	criterion, err := evaluateCriteria(ctx, r.Client, node, r.Config.Validation.Spec.ReadinessCriteria,
		r.ReadinessPrograms, r.ResourceSliceWatch.Enabled)
	if err != nil {
		if len(criterion) == 0 {
			return nil, "", fmt.Errorf("check readiness of node %q: %w", node.Name, err)
		}

		slog.WarnContext(ctx, "Readiness criterion could not be evaluated during scheduling gate release; "+
			"treating it as failed", "validationRequest", validationRequestName, "node", node.Name,
			"criterion", criterion, "error", err)
	}

	if len(criterion) != 0 {
		return nil, criterion, nil
	}

	return r.releaseGate(), "", nil
}

// A nil gate in releaseNodeFromSession means release was withheld. An omitted
// cordon/taint policy still permits restoring labels from a verified handoff.
func (r *ValidationRequestReconciler) releaseGate() *v1alpha1.SchedulingGateConfig {
	if gate := r.Config.Validation.Spec.SchedulingGate; gate != nil {
		return gate
	}

	return &v1alpha1.SchedulingGateConfig{}
}

func releaseNodeFromSession(node *corev1.Node, validationRequestName string, supersedeTests []string,
	schedulingGate *v1alpha1.SchedulingGateConfig) (bool, error) {
	entries, err := annotationutil.ParseValidationSession(node.Annotations[annotationutil.ValidationSessionKey])
	if err != nil {
		return false, err
	}

	// Clear older failures now, but keep the successful request as the Node
	// watch's retry key until quarantine or a saved identity clears.
	keepForRetry := supersedeTests != nil && deferRelease(node)
	remaining, sessionBecameEmpty := removeSessionEntry(entries, validationRequestName, supersedeTests, keepForRetry)

	changed := false

	if len(remaining) != len(entries) {
		if sessionBecameEmpty {
			delete(node.Annotations, annotationutil.ValidationSessionKey)
		} else {
			annotation, err := annotationutil.MarshalValidationSession(remaining)
			if err != nil {
				return false, err
			}

			node.Annotations[annotationutil.ValidationSessionKey] = annotation
		}

		changed = true
	}

	if node.Annotations[annotationActiveValidationRequest] == validationRequestName {
		delete(node.Annotations, annotationActiveValidationRequest)

		changed = true
	}

	if sessionBecameEmpty && schedulingGate != nil && canRelease(node) {
		return true, applySchedulingGateRelease(node, schedulingGate)
	}

	return changed, nil
}

func markNodeSessionEntryFailed(node *corev1.Node, validationRequestName string) (bool, error) {
	entries, err := annotationutil.ParseValidationSession(node.Annotations[annotationutil.ValidationSessionKey])
	if err != nil {
		return false, err
	}

	changed := false

	for i := range entries {
		if entries[i].Name == validationRequestName && !entries[i].Failed {
			entries[i].Failed = true
			changed = true
		}
	}

	if changed {
		annotation, err := annotationutil.MarshalValidationSession(entries)
		if err != nil {
			return false, err
		}

		node.Annotations[annotationutil.ValidationSessionKey] = annotation
	}

	if node.Annotations[annotationActiveValidationRequest] == validationRequestName {
		delete(node.Annotations, annotationActiveValidationRequest)

		changed = true
	}

	return changed, nil
}

func (r *ValidationRequestReconciler) releaseNodesFromFailedRequest(ctx context.Context,
	validationRequest *v1alpha1.ValidationRequest) error {
	for _, ns := range validationRequest.Spec.Nodes {
		err := r.patchNodeWithRetry(ctx, ns.Name, func(node *corev1.Node) (bool, error) {
			return markNodeSessionEntryFailed(node, validationRequest.Name)
		})
		if err != nil {
			return fmt.Errorf("mark node %q failed in session: %w", ns.Name, err)
		}
	}

	return nil
}

func (r *ValidationRequestReconciler) setActiveValidationRequest(ctx context.Context,
	nodeName, validationRequestName string) error {
	return r.patchNodeWithRetry(ctx, nodeName, func(node *corev1.Node) (bool, error) {
		if node.Annotations[annotationActiveValidationRequest] == validationRequestName {
			return false, nil
		}

		if node.Annotations == nil {
			node.Annotations = make(map[string]string)
		}

		node.Annotations[annotationActiveValidationRequest] = validationRequestName

		return true, nil
	})
}

func (r *ValidationRequestReconciler) evaluateHandoffReadiness(ctx context.Context, node *corev1.Node) (string, error) {
	return evaluateCriteria(ctx, r.Client, node, handoffCriteria(node, r.Config.Validation.Spec.ReadinessCriteria),
		r.ReadinessPrograms, r.ResourceSliceWatch.Enabled)
}

func (r *ValidationRequestReconciler) fetchDeletedAndNotReadyNodes(ctx context.Context,
	g *v1alpha1.TestGroupStatus) ([]string, []string, error) {
	var deletedNodes, nodesFailingReadiness []string

	for _, nodeName := range g.Nodes {
		exists, ready, err := r.checkGroupNodeReadiness(ctx, nodeName, g.Phase)
		if err != nil {
			return nil, nil, fmt.Errorf("check readiness of node %q: %w", nodeName, err)
		}

		if !exists {
			deletedNodes = append(deletedNodes, nodeName)
		} else if !ready {
			nodesFailingReadiness = append(nodesFailingReadiness, nodeName)
		}
	}

	return deletedNodes, nodesFailingReadiness, nil
}

func (r *ValidationRequestReconciler) checkGroupNodeReadiness(ctx context.Context, name string,
	phase v1alpha1.Phase) (exists, ready bool, err error) {
	key := client.ObjectKey{Name: name}

	var cached corev1.Node
	if err := r.Get(ctx, key, &cached); err != nil {
		return false, false, client.IgnoreNotFound(err)
	}

	criterion, err := r.evaluateHandoffReadiness(ctx, &cached)
	if err != nil || phase != v1alpha1.PhaseRunning || criterion != quarantineCriterion {
		return true, criterion == "", err
	}

	// The test result can arrive before the Node cache sees the recovery marker.
	// Confirm quarantine before failing a running attempt and consuming a retry.
	var live corev1.Node
	if err := r.APIReader.Get(ctx, key, &live); err != nil {
		return false, false, client.IgnoreNotFound(err)
	}

	if live.UID != cached.UID {
		return false, false, nil
	}

	criterion, err = r.evaluateHandoffReadiness(ctx, &live)

	return true, criterion == "", err
}

func (r *ValidationRequestReconciler) patchNodeWithRetry(ctx context.Context, nodeName string,
	mutate func(*corev1.Node) (changed bool, err error)) error {
	return kubeclient.RetryNodePatch(func() error {
		var node corev1.Node
		if err := r.APIReader.Get(ctx, client.ObjectKey{Name: nodeName}, &node); err != nil {
			return client.IgnoreNotFound(err)
		}

		original := node.DeepCopy()

		changed, err := mutate(&node)
		if err != nil {
			return err
		}

		// Deriving the validation-state label here prevents us from needing to call reconcileValidationStateLabel
		// each time we modify either the active-validation-request or validation-session annotations.
		labelChanged, err := reconcileValidationStateLabel(&node)
		if err != nil {
			return err
		}

		changed = changed || labelChanged

		if !changed {
			return nil
		}

		patch, err := kubeclient.VersionedNodeMergePatch(original, &node)
		if err != nil {
			return fmt.Errorf("build merge patch for node %q: %w", nodeName, err)
		}

		if patch == nil {
			return nil
		}

		return r.Patch(ctx, &node, client.RawPatch(types.MergePatchType, patch))
	})
}

func removeSessionEntry(entries []annotationutil.ValidationSessionEntry, validationRequestName string,
	supersedeTests []string, keepEntry bool) (remaining []annotationutil.ValidationSessionEntry, sessionBecameEmpty bool) {
	for _, e := range entries {
		if !keepEntry && e.Name == validationRequestName {
			continue
		}

		if supersedeTests != nil && e.Failed && sameTests(e.Tests, supersedeTests) {
			continue
		}

		remaining = append(remaining, e)
	}

	return remaining, len(entries) > 0 && len(remaining) == 0
}

// A deleted request no longer owns the cordon or taints. Only finish the
// deferred label restoration, after rechecking the live node on each retry.
func (r *ValidationRequestReconciler) retryLabelCleanup(ctx context.Context, name string) error {
	return r.patchNodeWithRetry(ctx, name, func(n *corev1.Node) (bool, error) {
		snapshot, err := annotationutil.ReadLabelSnapshot(n.Annotations)
		if err != nil || !snapshot.CleanupPending || !canRelease(n) {
			return false, err
		}

		_, criterion, err := r.schedulingGateForRelease(ctx, n, "")
		if err != nil || criterion != "" {
			return false, err
		}

		restoreRuleLabels(n, snapshot.Labels)

		return true, nil
	})
}

func restoreRuleLabels(node *corev1.Node, labels annotationutil.RuleLabels) {
	for key, label := range labels {
		label.Restore(node.Labels, key)
	}

	delete(node.Annotations, annotationutil.ValidationLabelsKey)
}

func applySchedulingGateRelease(node *corev1.Node, schedulingGate *v1alpha1.SchedulingGateConfig) error {
	snapshot, err := annotationutil.ReadLabelSnapshot(node.Annotations)
	if err != nil {
		return err
	}

	restoreRuleLabels(node, snapshot.Labels)

	if schedulingGate.Cordon.Remove && node.Spec.Unschedulable {
		node.Spec.Unschedulable = false

		if len(schedulingGate.Cordon.LabelPrefix) != 0 {
			releaseCordonLabels(node, schedulingGate.Cordon.LabelPrefix)
		}
	}

	node.Spec.Taints, _ = removeConfiguredTaints(node.Spec.Taints, schedulingGate.Taints)

	return nil
}

func releaseCordonLabels(node *corev1.Node, prefix string) {
	if node.Labels == nil {
		node.Labels = map[string]string{}
	}

	delete(node.Labels, labels.Key(prefix, labels.CordonedBySuffix))
	delete(node.Labels, labels.Key(prefix, labels.CordonedReasonSuffix))
	delete(node.Labels, labels.Key(prefix, labels.CordonedTimestampSuffix))

	node.Labels[labels.Key(prefix, labels.UncordonedBySuffix)] = labels.ServiceName
	node.Labels[labels.Key(prefix, labels.UncordonedTimestampSuffix)] = time.Now().UTC().Format(labels.TimestampFormat)
	node.Labels[labels.Key(prefix, labels.UncordonedReasonSuffix)] = uncordonReasonValidationSucceeded
}

func removeConfiguredTaints(taints []corev1.Taint, configuredTaints []v1alpha1.TaintConfig) ([]corev1.Taint, bool) {
	remaining := slices.DeleteFunc(slices.Clone(taints), func(t corev1.Taint) bool {
		return slices.ContainsFunc(configuredTaints, func(cfg v1alpha1.TaintConfig) bool {
			return cfg.Remove && taintMatches(t, cfg)
		})
	})

	return remaining, len(remaining) != len(taints)
}

func taintMatches(nodeTaint corev1.Taint, taintCfg v1alpha1.TaintConfig) bool {
	return nodeTaint.Key == taintCfg.Key &&
		nodeTaint.Value == taintCfg.Value &&
		nodeTaint.Effect == taintCfg.Effect
}

func sameTests(a, b []string) bool {
	sortedA := append([]string{}, a...)
	sortedB := append([]string{}, b...)

	sort.Strings(sortedA)
	sort.Strings(sortedB)

	return slices.Equal(sortedA, sortedB)
}
