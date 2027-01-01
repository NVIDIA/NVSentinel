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

package validation

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"

	a "github.com/nvidia/nvsentinel/commons/pkg/annotation"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/coldstart"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/common"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/informer"
)

func (c *ValidationClient) UsesHandoff() bool { return c != nil && c.eventHandoff }

// Suspend replaces the recovered placeholder with the new active fault, even
// when its entity key matches. The original request may already exist.
func Suspend(n *corev1.Node) error {
	h, err := a.ReadHandoffs(n.Annotations[a.HandoffKey])
	if err != nil {
		return err
	}

	changed, partial := false, false
	q := n.Annotations[common.QuarantineHealthEventAnnotationKey]

	for i, e := range h.Entries {
		if !tracksSnapshot(e) {
			continue
		}

		if e.NodeUID != n.UID || e.Snapshot != a.Snapshot(q) {
			return fmt.Errorf("quarantine changed during %q", e.RequestName)
		}

		partial = partial || e.State == a.Suspended
		h.Entries[i].State = a.Suspended
		h.Entries[i].Snapshot = ""
		changed = true
	}

	if !changed {
		return nil
	}

	if !partial {
		delete(n.Annotations, common.QuarantineHealthEventAnnotationKey)
	}

	return h.Store(n.Annotations)
}

// A suspended entry keeps its snapshot only while replay is clearing part
// of the original record. A new fault joins that remainder and ends replay.
func tracksSnapshot(e a.Handoff) bool {
	return e.State == a.Creating || (e.State == a.Suspended && e.Snapshot != "")
}

// ErrObsoleteRecovery stops a confirmed or superseded recovery from clearing a later fault.
var ErrObsoleteRecovery = errors.New("obsolete validation recovery")

// CheckRecovery also runs before a partial recovery mutates the fault set.
func (c *ValidationClient) CheckRecovery(n *corev1.Node, id string) error {
	if !c.UsesHandoff() {
		return nil
	}

	h, err := a.ReadHandoffs(n.Annotations[a.HandoffKey])
	if err != nil {
		return err
	}

	for _, e := range h.Entries {
		if e.RecoveryID != id && !slices.Contains(e.Resumed, id) {
			continue
		}

		if e.NodeUID != n.UID {
			return fmt.Errorf("node replaced during %q", e.RequestName)
		}

		if e.State != a.Creating || e.CurrentRecovery() != id {
			return ErrObsoleteRecovery
		}
	}

	return nil
}

// TrackRecovery runs in the same versioned Node mutation as the fault removal.
// An empty remainder means the final record stays in place until confirmation.
func (c *ValidationClient) TrackRecovery(ctx context.Context, n *corev1.Node, id, remaining string) error {
	if !c.UsesHandoff() || n.Annotations[a.HandoffKey] == "" {
		return nil
	}

	h, err := a.ReadHandoffs(n.Annotations[a.HandoffKey])
	if err != nil {
		return err
	}

	for i := range h.Entries {
		e := &h.Entries[i]
		if !tracksSnapshot(*e) {
			continue
		}

		if err := trackRecovery(ctx, n, e, id, remaining); err != nil {
			return err
		}
	}

	return h.Store(n.Annotations)
}

func trackRecovery(ctx context.Context, n *corev1.Node, e *a.Handoff, id, remaining string) error {
	if e.NodeUID != n.UID || e.Snapshot != a.Snapshot(n.Annotations[common.QuarantineHealthEventAnnotationKey]) {
		return fmt.Errorf("quarantine changed during %q", e.RequestName)
	}

	if previous := e.CurrentRecovery(); previous != id {
		later, err := coldstart.RecoveryAfter(ctx, id, previous, e.Position)
		if err != nil {
			return err
		}

		if !later {
			return ErrObsoleteRecovery
		}

		if remaining == "" && e.State == a.Creating {
			e.Resumed = append(e.Resumed, id)
			e.Position = coldstart.RecoveryPosition(ctx, id)
		}
	}

	if remaining != "" {
		// Only a fully recovered placeholder may bypass the quarantine check.
		e.State = a.Suspended
		e.Snapshot = a.Snapshot(remaining)
	}

	return nil
}

type Cleanup func(*corev1.Node) error

// Legacy request names use a hex session hash and carry no recovery identity.
// Keep retries deterministic without adopting a legacy request or its result.
const handoffSessionPrefix = "h"

func targetsOnlyNode(obj *unstructured.Unstructured, name string) bool {
	nodes, _, _ := unstructured.NestedSlice(obj.Object, "spec", "nodes")
	return len(nodes) == 1 && reflect.DeepEqual(nodes[0], map[string]any{"name": name})
}

func matchesRequiredTests(tests, required []string) bool {
	slices.Sort(tests)

	return len(tests) > 0 && slices.Equal(tests, slices.Sorted(slices.Values(required)))
}

func (c *ValidationClient) renderHandoff(n *corev1.Node, tests []string, session, trace, span string) (
	*unstructured.Unstructured, error) {
	obj, err := c.renderRequest(n, tests, handoffSessionPrefix+session, trace, span)
	if err != nil {
		return nil, coldstart.PermanentError(err)
	}

	if !targetsOnlyNode(obj, n.Name) {
		return nil, coldstart.PermanentError(fmt.Errorf("validation request template must target only node %q", n.Name))
	}

	selected, _, err := unstructured.NestedStringSlice(obj.Object, "spec", "tests")
	if err != nil || (len(selected) > 0 && !matchesRequiredTests(selected, tests)) {
		return nil, coldstart.PermanentError(
			fmt.Errorf("validation request template does not match required tests %v", tests))
	}

	// A resumed request and the aggregate can require different tests.
	if len(selected) == 0 {
		if err := unstructured.SetNestedStringSlice(obj.Object, tests, "spec", "tests"); err != nil {
			return nil, coldstart.PermanentError(err)
		}
	}

	return obj, nil
}

// PrepareHandoff persists the intent before any create. The returned mutation
// runs in the same versioned patch as the normal FQ annotation cleanup.
func (c *ValidationClient) PrepareHandoff(ctx context.Context, n *corev1.Node, expected map[string]string,
	tests []string, session, id, trace, span string) (Cleanup, error) {
	obj, err := c.renderHandoff(n, tests, session, trace, span)
	if err != nil {
		return nil, err
	}

	next := a.Handoff{NodeUID: n.UID, RequestName: obj.GetName(), RecoveryID: id, Session: session,
		Tests: tests, State: a.Creating, Position: coldstart.RecoveryPosition(ctx, id),
		Snapshot: a.Snapshot(expected[common.QuarantineHealthEventAnnotationKey])}

	var pending []a.Handoff

	var requests []*unstructured.Unstructured

	err = c.k8sClient.UpdateNode(informer.WithNodeUID(ctx, n.UID), n.Name, func(live *corev1.Node) error {
		var err error

		pending, err = stage(live, expected, next)
		if err != nil {
			return err
		}

		// Resumed requests can render differently. Check all of them before the Node patch.
		requests = make([]*unstructured.Unstructured, len(pending))
		for i, e := range pending {
			requests[i] = obj
			if e.Session != session || !slices.Equal(e.Tests, tests) {
				requests[i], err = c.renderHandoff(n, e.Tests, e.Session, trace, span)
				if err != nil {
					return err
				}
			}
		}

		return nil
	})
	if err != nil {
		return nil, err
	}

	return c.ensureHandoffs(ctx, n, expected, pending, requests)
}

// RetryHandoff uses only staged requests. Never start or resume a session from a retry.
func (c *ValidationClient) RetryHandoff(ctx context.Context, n *corev1.Node, pending []a.Handoff) (Cleanup, error) {
	requests := make([]*unstructured.Unstructured, len(pending))
	for i, e := range pending {
		obj, err := c.renderHandoff(n, e.Tests, e.Session, "", "")
		if err != nil {
			return nil, err
		}

		requests[i] = obj
	}

	return c.ensureHandoffs(ctx, n, n.Annotations, pending, requests)
}

func (c *ValidationClient) ensureHandoffs(ctx context.Context, n *corev1.Node, expected map[string]string,
	pending []a.Handoff, requests []*unstructured.Unstructured) (Cleanup, error) {
	for i, e := range pending {
		uid, err := c.ensureRequest(ctx, n, e, requests[i])
		if err != nil {
			return nil, err
		}

		pending[i].RequestUID = uid
	}

	return func(live *corev1.Node) error { return confirm(live, expected, pending) }, nil
}

func unchanged(n *corev1.Node, expected map[string]string) bool {
	return expected[common.QuarantineHealthEventAnnotationKey] != "" &&
		n.Annotations[common.QuarantineHealthEventAnnotationKey] == expected[common.QuarantineHealthEventAnnotationKey] &&
		n.Annotations[common.QuarantineValidationHealthEventAnnotationKey] ==
			expected[common.QuarantineValidationHealthEventAnnotationKey]
}

func validIntent(n *corev1.Node, next a.Handoff) bool {
	return next.NodeUID == n.UID && n.UID != "" && next.RecoveryID != "" && next.RequestName != ""
}

func resume(e *a.Handoff, next a.Handoff) error {
	if e.NodeUID != next.NodeUID {
		return fmt.Errorf("node replaced during %q", e.RequestName)
	}

	if e.State == a.Suspended {
		if next.RecoveryID == e.RecoveryID || slices.Contains(e.Resumed, next.RecoveryID) {
			return fmt.Errorf("stale recovery for %q", e.RequestName)
		}

		e.Resumed = append(e.Resumed, next.RecoveryID)
		e.Position = next.Position
		e.State = a.Creating
		e.Snapshot = next.Snapshot
	}

	if e.CurrentRecovery() != next.RecoveryID || e.Snapshot != next.Snapshot {
		return fmt.Errorf("recovery changed for %q", e.RequestName)
	}

	if e.RequestName == next.RequestName && !slices.Equal(e.Tests, next.Tests) {
		return fmt.Errorf("tests changed for %q", e.RequestName)
	}

	return nil
}

func stage(n *corev1.Node, expected map[string]string, next a.Handoff) ([]a.Handoff, error) {
	if !unchanged(n, expected) || !validIntent(n, next) {
		return nil, fmt.Errorf("missing or stale recovery for %q", n.Name)
	}

	h, err := a.ReadHandoffs(n.Annotations[a.HandoffKey])
	if err != nil {
		return nil, err
	}

	var pending []a.Handoff

	covered := false

	for i := range h.Entries {
		e := &h.Entries[i]
		if e.State == a.Confirmed {
			if e.RequestName == next.RequestName {
				return nil, fmt.Errorf("request name reused: %q", e.RequestName)
			}

			continue
		}

		if err := resume(e, next); err != nil {
			return nil, err
		}

		covered = covered || slices.Equal(e.Tests, next.Tests)
		pending = append(pending, *e)
	}

	if !covered {
		h.Entries = append(h.Entries, next)
		pending = append(pending, next)
	}

	return pending, h.Store(n.Annotations)
}

func sameAttempt(e, p a.Handoff) bool {
	return p.RequestUID != "" && e.State == a.Creating && e.CurrentRecovery() == p.CurrentRecovery() &&
		e.Session == p.Session &&
		e.RecoveryID == p.RecoveryID && e.Snapshot == p.Snapshot && e.NodeUID == p.NodeUID && slices.Equal(e.Tests, p.Tests)
}

func confirm(n *corev1.Node, expected map[string]string, pending []a.Handoff) error {
	if !unchanged(n, expected) {
		return fmt.Errorf("quarantine changed on %q", n.Name)
	}

	h, err := a.ReadHandoffs(n.Annotations[a.HandoffKey])
	if err != nil {
		return err
	}

	snapshot, err := a.ReadLabelSnapshot(n.Annotations)
	if err != nil {
		return err
	}

	labels, err := handoffLabels(n, snapshot.Labels)
	if err != nil {
		return err
	}

	snapshot.Labels.Merge(labels)

	for _, p := range pending {
		i := slices.IndexFunc(h.Entries, func(e a.Handoff) bool { return e.RequestName == p.RequestName })
		if i < 0 || p.NodeUID != n.UID {
			return fmt.Errorf("lost handoff for %q", p.RequestName)
		}

		e := &h.Entries[i]
		if !sameAttempt(*e, p) {
			return fmt.Errorf("superseded handoff for %q", p.RequestName)
		}

		e.RequestUID = p.RequestUID
		e.Labels = labels
		e.State = a.Confirmed
		e.Snapshot = ""
		e.Position = nil

		snapshot.Track(*e)
	}

	if err := h.Store(n.Annotations); err != nil {
		return err
	}

	return snapshot.Store(n.Annotations)
}

// A new validation inherits the earliest baseline and advances the revision
// per key, even if the previous request is still waiting for registration.
func handoffLabels(n *corev1.Node, held a.RuleLabels) (a.RuleLabels, error) {
	raw := n.Annotations[common.QuarantineHealthEventAppliedLabelsAnnotationKey]

	applied, err := informer.ParseAppliedLabelsAnnotation(raw)
	if err != nil || len(applied) == 0 {
		return nil, err
	}

	labels := a.RuleLabels{}

	for _, label := range applied {
		if label.Original == nil && !label.Introduced {
			continue // No ownership information in a legacy quarantine.
		}

		previous, exists := held[label.Key]
		original := label.Original

		if exists {
			original = previous.Original
		}

		labels[label.Key] = a.RuleLabel{Value: label.Value, Original: original, Revision: previous.Revision + 1}
	}

	return labels, nil
}

func (c *ValidationClient) ensureRequest(ctx context.Context, n *corev1.Node, e a.Handoff,
	obj *unstructured.Unstructured) (types.UID, error) {
	obj.SetName(e.RequestName)

	annotations := obj.GetAnnotations()
	if annotations == nil {
		annotations = map[string]string{}
	}

	annotations[a.RecoveryKey] = e.RecoveryID
	obj.SetAnnotations(annotations)

	resource := c.k8sClient.DynamicClient.Resource(c.resourceGVR)

	actual, err := resource.Create(ctx, obj, metav1.CreateOptions{})
	if apierrors.IsAlreadyExists(err) {
		actual, err = resource.Get(ctx, e.RequestName, metav1.GetOptions{})
	}

	if err != nil {
		return "", fmt.Errorf("ensure validation request %q: %w", e.RequestName, err)
	}

	if err := validateRequest(actual, n, e); err != nil {
		return "", err
	}

	return actual.GetUID(), nil
}

func validateRequest(actual *unstructured.Unstructured, n *corev1.Node, e a.Handoff) error {
	owner := slices.ContainsFunc(actual.GetOwnerReferences(), func(ref metav1.OwnerReference) bool {
		return ref.Kind == "Node" && ref.Name == n.Name && ref.UID == n.UID
	})
	if !owner || actual.GetUID() == "" || actual.GetDeletionTimestamp() != nil ||
		actual.GetAnnotations()[a.RecoveryKey] != e.RecoveryID || !targetsOnlyNode(actual, n.Name) {
		return fmt.Errorf("validation request %q does not match recovery", e.RequestName)
	}

	// Unlike a template, a stored request with no tests would run lifecycle-manager's defaults.
	tests, _, err := unstructured.NestedStringSlice(actual.Object, "spec", "tests")
	if err != nil || !matchesRequiredTests(tests, e.Tests) {
		return coldstart.PermanentError(fmt.Errorf(
			"validation request %q must explicitly list the required tests %v in spec.tests", e.RequestName, e.Tests))
	}

	return nil
}
