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
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	a "github.com/nvidia/nvsentinel/commons/pkg/annotation"
	"github.com/nvidia/nvsentinel/lifecycle-manager/api/v1alpha1"
)

const quarantineCriterion = "not-under-quarantine"

const defaultQuarantineCheck = `!(has(node.metadata.annotations) &&
 "quarantineHealthEvent" in node.metadata.annotations)`

const quarantineRecord = "quarantineHealthEvent"

const confirmedRequestField = "handoff.confirmedRequest"

// Older controllers consume confirmed entries without preserving their labels.
// Include those requests in the watch and in the same identity checks as a
// live handoff. Never copy a consumed entry back into the pending annotation.
func nodeHandoffs(annotations map[string]string) (a.Handoffs, error) {
	h, err := a.ReadHandoffs(annotations[a.HandoffKey])
	if err != nil {
		return h, err
	}

	snapshot, err := a.ReadLabelSnapshot(annotations)
	if err != nil {
		return h, err
	}

	for _, saved := range snapshot.Pending {
		i := slices.IndexFunc(h.Entries, func(e a.Handoff) bool { return e.RequestName == saved.RequestName })
		if i < 0 {
			h.Entries = append(h.Entries, saved)
		} else if live := h.Entries[i]; live.RequestUID != saved.RequestUID || live.NodeUID != saved.NodeUID ||
			live.RecoveryID != saved.RecoveryID || live.State != a.Confirmed || !sameTests(live.Tests, saved.Tests) {
			return h, fmt.Errorf("label snapshot identity changed for %q", saved.RequestName)
		}
	}

	return h, nil
}

func confirmedRequests(obj client.Object) []string {
	h, err := nodeHandoffs(obj.GetAnnotations())
	if err != nil {
		logf.Log.Error(err, "Invalid validation handoff", "node", obj.GetName())
		return nil
	}

	var names []string

	for _, e := range h.Entries {
		if e.State == a.Confirmed {
			names = append(names, e.RequestName)
		}
	}

	return names
}

// A deleted request is normally a no-op. Only check the API server when a
// confirmed handoff still references it and the cache may be behind.
func (r *ValidationRequestReconciler) handleRequestReadError(ctx context.Context, name string, readErr error) error {
	if !apierrors.IsNotFound(readErr) || r.handoffCache == nil {
		return client.IgnoreNotFound(fmt.Errorf("get ValidationRequest %q: %w", name, readErr))
	}

	var nodes corev1.NodeList
	if err := r.handoffCache.List(ctx, &nodes, client.MatchingFields{confirmedRequestField: name}); err != nil {
		return fmt.Errorf("find handoffs for %q: %w", name, err)
	}

	if len(nodes.Items) == 0 {
		return nil
	}

	err := r.APIReader.Get(ctx, client.ObjectKey{Name: name}, &v1alpha1.ValidationRequest{})
	if !apierrors.IsNotFound(err) {
		return err
	}

	for i := range nodes.Items {
		node := &nodes.Items[i]
		h, _ := nodeHandoffs(node.Annotations)

		for _, e := range h.Entries {
			if e.RequestName == name {
				logf.FromContext(ctx).Error(err, "Confirmed ValidationRequest missing; retaining scheduling gate",
					"node", node.Name, "validationRequest", name, "requestUID", e.RequestUID)
			}
		}
	}

	return nil
}

func deferRelease(n *corev1.Node) bool {
	_, quarantine := n.Annotations[quarantineRecord]
	return quarantine && n.Annotations[a.HandoffKey] == ""
}

func hasReleaseHold(n *corev1.Node) bool {
	_, q := n.Annotations[quarantineRecord]
	_, pending := n.Annotations[a.HandoffKey]

	if q || pending {
		return true
	}

	snapshot, err := a.ReadLabelSnapshot(n.Annotations)

	return err != nil || len(snapshot.Pending) != 0
}

// Only the built-in quarantine check can ignore a fully recovered record.
// Other criteria must see the original Node, including custom CEL expressions.
func handoffCriteria(n *corev1.Node, criteria []v1alpha1.CriteriaSpec) []v1alpha1.CriteriaSpec {
	raw := n.Annotations[quarantineRecord]
	if raw == "" {
		return criteria
	}

	h, err := a.ReadHandoffs(n.Annotations[a.HandoffKey])
	if err != nil {
		return criteria
	}

	for _, e := range h.Entries {
		if e.State != a.Creating || e.NodeUID != n.UID || e.Snapshot != a.Snapshot(raw) {
			continue
		}

		return slices.DeleteFunc(slices.Clone(criteria), func(c v1alpha1.CriteriaSpec) bool {
			return c.Name == quarantineCriterion &&
				slices.Equal(strings.Fields(c.Expression), strings.Fields(defaultQuarantineCheck))
		})
	}

	return criteria
}

// A successful request can still own a session entry when the quarantine
// criterion is disabled. Only retry release for that entry, never for an
// arbitrary node whose quarantine happens to disappear.
func (r *ValidationRequestReconciler) retryDeferredRelease(ctx context.Context, vr *v1alpha1.ValidationRequest) error {
	for _, ns := range vr.Spec.Nodes {
		var cached corev1.Node

		err := r.Get(ctx, client.ObjectKey{Name: ns.Name}, &cached)
		if client.IgnoreNotFound(err) != nil {
			return err
		}

		if !awaitsRelease(&cached, vr.Name) {
			continue
		}

		err = r.patchNodeWithRetry(ctx, ns.Name, func(n *corev1.Node) (bool, error) {
			if !awaitsRelease(n, vr.Name) {
				return false, nil
			}

			if err := r.verifyCurrentRequest(ctx, vr); err != nil {
				return false, err
			}

			return r.releaseSucceeded(ctx, n, vr.Name, nil)
		})
		if err != nil {
			return err
		}
	}

	return nil
}

func awaitsRelease(n *corev1.Node, name string) bool {
	return !hasReleaseHold(n) && registeredRequest(n, name) != nil
}

func registeredRequest(n *corev1.Node, name string) *a.ValidationSessionEntry {
	entries, err := a.ParseValidationSession(n.Annotations[a.ValidationSessionKey])
	if err != nil {
		return nil
	}

	for i, e := range entries {
		if e.Name == name && !e.Failed {
			return &entries[i]
		}
	}

	return nil
}

// Never supersede failures of a new default test that this request did not run.
func testsForRelease(n *corev1.Node, vr *v1alpha1.ValidationRequest, tests []string) []string {
	if vr.Annotations[a.RecoveryKey] == "" || len(vr.Spec.Tests) != 0 {
		return tests
	}

	if entry := registeredRequest(n, vr.Name); entry != nil {
		return entry.Tests
	}

	return nil
}

// Only native, single-node FQ requests carry a recovery identity. Reconcile
// terminal requests too: an older LM may already have finished the tests.
func (r *ValidationRequestReconciler) acceptHandoff(ctx context.Context, vr *v1alpha1.ValidationRequest) (bool, error) {
	if vr.Annotations[a.RecoveryKey] == "" {
		return false, nil
	}

	if len(vr.Spec.Nodes) != 1 {
		return false, fmt.Errorf("handoff %q must target one node", vr.Name)
	}

	var (
		registered *a.ValidationSessionEntry
		wait       bool
	)

	err := r.patchNodeWithRetry(ctx, vr.Spec.Nodes[0].Name, func(n *corev1.Node) (bool, error) {
		wait = false
		registered = nil

		h, err := nodeHandoffs(n.Annotations)
		if err != nil {
			return false, err
		}

		for _, e := range h.Entries {
			if e.RequestName != vr.Name {
				continue
			}

			if e.State != a.Confirmed {
				wait = true
				return false, nil
			}

			if err := r.verifyHandoff(ctx, n, e, vr); err != nil {
				return false, err
			}

			return r.finishHandoff(ctx, n, vr, e)
		}

		// Manual cancellation can remove an unconfirmed entry after create.
		// Only registration proves a missing marker was actually accepted.
		if vr.Status.Phase == v1alpha1.PhasePending {
			registered = registeredRequest(n, vr.Name)
			wait = registered == nil
		}

		return false, nil
	})
	if err != nil {
		return false, err
	}

	return wait, r.restoreHandoffTests(vr, registered)
}

// A restart can change defaultTests between registration and group creation.
// Resolve defaults on the local request only; the controller writes status, not spec.
func (r *ValidationRequestReconciler) restoreHandoffTests(vr *v1alpha1.ValidationRequest,
	entry *a.ValidationSessionEntry) error {
	if entry == nil {
		return nil
	}

	tests := entry.Tests
	if len(tests) == 0 || (len(vr.Spec.Tests) != 0 && !sameTests(vr.Spec.Tests, tests)) {
		return fmt.Errorf("validation request %q does not match registered tests %v", vr.Name, tests)
	}

	for _, test := range tests {
		if _, ok := r.Config.Validation.Spec.Tests[test]; !ok {
			return fmt.Errorf("registered test %q for %q is no longer configured", test, vr.Name)
		}
	}

	vr.Spec.Tests = tests

	return nil
}

// Recheck the live request on each Node patch attempt. A stale cached
// success must not release a hold for a deleted or replaced request.
func (r *ValidationRequestReconciler) verifyCurrentRequest(ctx context.Context, vr *v1alpha1.ValidationRequest) error {
	var live v1alpha1.ValidationRequest
	if err := r.APIReader.Get(ctx, client.ObjectKeyFromObject(vr), &live); err != nil {
		return fmt.Errorf("read pending request %q: %w", vr.Name, err)
	}

	if live.DeletionTimestamp != nil || live.UID != vr.UID || live.ResourceVersion != vr.ResourceVersion {
		return fmt.Errorf("handoff identity or version changed for %q", vr.Name)
	}

	return nil
}

func (r *ValidationRequestReconciler) verifyHandoff(ctx context.Context, n *corev1.Node,
	e a.Handoff, vr *v1alpha1.ValidationRequest) error {
	if err := r.verifyCurrentRequest(ctx, vr); err != nil {
		return err
	}

	owned := slices.ContainsFunc(vr.OwnerReferences, func(ref metav1.OwnerReference) bool {
		return ref.Kind == "Node" && ref.UID == n.UID && ref.Name == n.Name
	})
	if !owned || n.UID != e.NodeUID || vr.UID != e.RequestUID || vr.Annotations[a.RecoveryKey] != e.RecoveryID {
		return fmt.Errorf("handoff identity changed for %q", vr.Name)
	}

	if !sameTests(e.Tests, resolveValidationRequestTests(vr, r.Config)) {
		return fmt.Errorf("validation request %q does not match required tests %v", vr.Name, e.Tests)
	}

	return nil
}

// Consume only the matching marker. A snapshot-only match means the older
// controller already consumed the marker and may have released the node.
func consumeHandoff(n *corev1.Node, incoming a.Handoff) (bool, error) {
	remaining, err := a.ReadHandoffs(n.Annotations[a.HandoffKey])
	if err != nil {
		return false, err
	}

	before := len(remaining.Entries)
	remaining.Entries = slices.DeleteFunc(remaining.Entries, func(e a.Handoff) bool {
		return e.RequestName == incoming.RequestName
	})

	snapshot, err := a.ReadLabelSnapshot(n.Annotations)
	if err != nil {
		return false, err
	}

	snapshot.Labels.Merge(incoming.Labels)
	snapshot.Accept(incoming.RequestName)

	if err := snapshot.Store(n.Annotations); err != nil {
		return false, err
	}

	return len(remaining.Entries) != before, remaining.Store(n.Annotations)
}

func (r *ValidationRequestReconciler) finishHandoff(ctx context.Context, n *corev1.Node,
	vr *v1alpha1.ValidationRequest, incoming a.Handoff) (bool, error) {
	tests := resolveValidationRequestTests(vr, r.Config)
	if entry := registeredRequest(n, vr.Name); entry != nil && !sameTests(entry.Tests, tests) {
		return false, fmt.Errorf("validation request %q already registered with different tests %v", vr.Name, entry.Tests)
	}

	if vr.Status.Phase == v1alpha1.PhaseSucceeded {
		return r.releaseSucceeded(ctx, n, vr.Name, &incoming)
	}

	if _, err := consumeHandoff(n, incoming); err != nil {
		return false, err
	}

	if _, err := registerSession(n, vr.Name, tests); err != nil {
		return false, err
	}

	if vr.Status.Phase == v1alpha1.PhaseFailed {
		if _, err := markNodeSessionEntryFailed(n, vr.Name); err != nil {
			return false, err
		}
	}

	return true, nil
}

// Keep the session or confirmed marker visible to the Node watch until ready.
func (r *ValidationRequestReconciler) releaseSucceeded(ctx context.Context, n *corev1.Node,
	name string, incoming *a.Handoff) (bool, error) {
	if _, quarantined := n.Annotations[quarantineRecord]; quarantined {
		return false, nil
	}

	gate, criterion, err := r.schedulingGateForRelease(ctx, n, name)
	if err != nil || criterion != "" {
		return false, err
	}

	if incoming == nil {
		// A deferred release retires only this session entry, never newer failures.
		return releaseNodeFromSession(n, name, nil, gate)
	}

	// An older controller may already have retired the session entry.
	marker, err := consumeHandoff(n, *incoming)
	if err != nil {
		return false, err
	}

	if !marker && registeredRequest(n, name) == nil {
		// The old controller finished release. Do not undo a later cordon or taint.
		gate = &v1alpha1.SchedulingGateConfig{}
	}

	if _, err := releaseNodeFromSession(n, name, nil, nil); err != nil {
		return false, err
	}

	if canRelease(n) {
		return true, applySchedulingGateRelease(n, gate)
	}

	return true, nil
}

func canRelease(n *corev1.Node) bool {
	return !hasReleaseHold(n) && n.Annotations[a.ValidationSessionKey] == "" &&
		n.Annotations[annotationActiveValidationRequest] == ""
}
