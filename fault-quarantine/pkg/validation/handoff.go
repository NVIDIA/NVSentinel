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

package validation

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"slices"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"

	annotationutil "github.com/nvidia/nvsentinel/commons/pkg/annotation"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/common"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/informer"
)

const nativeRequestResource = "validationrequests"

func (c *ValidationClient) usesEventHandoff(gvr schema.GroupVersionResource) bool {
	return !c.nodeSessionMode && gvr.Group == "nvsentinel.nvidia.com" && gvr.Resource == nativeRequestResource
}

func (c *ValidationClient) createValidationRequestHandoff(ctx context.Context, gvr schema.GroupVersionResource,
	obj *unstructured.Unstructured) (informer.NodeCleanupGuard, bool, error) {
	if c.k8sClient.DryRunMode {
		slog.InfoContext(ctx, "DryRun mode enabled, skipping ValidationRequest creation", "name", obj.GetName())
		return nil, false, nil
	}

	resource := c.k8sClient.DynamicClient.Resource(gvr)
	eventHandoff := c.usesEventHandoff(gvr)
	created, err := resource.Create(ctx, obj, metav1.CreateOptions{})

	if apierrors.IsAlreadyExists(err) && !eventHandoff {
		return nil, false, nil
	}

	if apierrors.IsAlreadyExists(err) {
		created, err = resource.Get(ctx, obj.GetName(), metav1.GetOptions{})
	}

	if err != nil {
		if eventHandoff {
			err = errors.Join(common.ErrValidationHandoffPending, common.ErrValidationRequestNotPersisted, err)
		}

		return nil, false, fmt.Errorf("failed to create ValidationRequest %s: %w", obj.GetName(), err)
	}

	if !eventHandoff {
		return nil, true, nil
	}

	if err := c.checkValidationRequestHandoff(ctx, obj, created); err != nil {
		return nil, recoveryID(obj) == recoveryID(created), errors.Join(common.ErrValidationHandoffPending, err)
	}

	return c.validationCleanupGuard(created), true, nil
}

// observeValidationHandoff reads an existing native request without registering a hold.
func (c *ValidationClient) observeValidationHandoff(ctx context.Context,
	expected *unstructured.Unstructured) (string, informer.NodeCleanupGuard, error) {
	resource := expected.GroupVersionKind().GroupVersion().WithResource(nativeRequestResource)

	actual, err := c.k8sClient.DynamicClient.Resource(resource).Get(ctx, expected.GetName(), metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		// Active faults can carry validation sources before recovery creates a request.
		return "", nil, nil
	}

	if err != nil {
		return "", nil, err
	}

	id := actual.GetAnnotations()[common.ValidationRecoveryEventID]
	if id == "" {
		return "", nil, nil
	}

	annotations := expected.GetAnnotations()
	if annotations == nil {
		annotations = map[string]string{}
	}

	annotations[common.ValidationRecoveryEventID] = id
	expected.SetAnnotations(annotations)

	if err := c.checkValidationRequestHandoff(ctx, expected, actual); err != nil {
		return id, nil, err
	}

	return id, c.validationCleanupGuard(actual), nil
}

// checkValidationRequestHandoff observes LM's session without writing it.
func (c *ValidationClient) checkValidationRequestHandoff(ctx context.Context,
	requested, actual *unstructured.Unstructured) error {
	if recoveryID(requested) != recoveryID(actual) {
		return fmt.Errorf("ValidationRequest %s belongs to a different recovery event", actual.GetName())
	}

	if !actual.GetDeletionTimestamp().IsZero() {
		return fmt.Errorf("ValidationRequest %s is being deleted; keeping quarantine", actual.GetName())
	}

	phase, _, err := unstructured.NestedString(actual.Object, "status", "phase")
	if err != nil {
		return fmt.Errorf("read ValidationRequest phase: %w", err)
	}

	if phase == "Failed" {
		return fmt.Errorf("ValidationRequest %s is already %s; keeping quarantine", actual.GetName(), phase)
	}

	names, entry, err := validationRequestHold(actual)
	if err != nil {
		return err
	}

	if err := checkValidationRequestOwner(requested, actual, names); err != nil {
		return err
	}

	if !reflect.DeepEqual(requested.Object["spec"], actual.Object["spec"]) {
		return fmt.Errorf("ValidationRequest %s has a different spec; keeping quarantine", actual.GetName())
	}

	for _, name := range names {
		if err := c.checkValidationNode(ctx, actual, name, entry, phase == "Succeeded"); err != nil {
			return err
		}
	}

	return nil
}

func (c *ValidationClient) checkValidationNode(ctx context.Context, request *unstructured.Unstructured,
	name string, entry annotationutil.ValidationSessionEntry, succeeded bool) error {
	node, err := c.k8sClient.Clientset.CoreV1().Nodes().Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("get validation node %s: %w", name, err)
	}

	uid := validationNodeUID(request, name)
	if uid == "" || node.UID != uid {
		return fmt.Errorf("validation node %s identity does not match; keeping quarantine", name)
	}

	return checkValidationSession(node.Annotations[annotationutil.ValidationSessionKey], entry, succeeded)
}

func checkValidationSession(value string, entry annotationutil.ValidationSessionEntry, succeeded bool) error {
	entries, err := annotationutil.ParseValidationSession(value)
	if err != nil {
		return fmt.Errorf("read validation session: %w", err)
	}

	for _, hold := range entries {
		if hold.Name != entry.Name {
			continue
		}

		if succeeded || hold.Failed {
			return fmt.Errorf("ValidationRequest %s hold is not ready; keeping quarantine", entry.Name)
		}

		for _, test := range entry.Tests {
			if !slices.Contains(hold.Tests, test) {
				return fmt.Errorf("ValidationRequest %s tests are not registered; keeping quarantine", entry.Name)
			}
		}

		return nil
	}

	if succeeded {
		return nil
	}

	return fmt.Errorf("ValidationRequest %s: %w; keeping quarantine", entry.Name, common.ErrAwaitingValidationRegistration)
}

func (c *ValidationClient) confirmValidationRequest(ctx context.Context,
	actual *unstructured.Unstructured) error {
	resource := actual.GroupVersionKind().GroupVersion().WithResource(nativeRequestResource)

	latest, err := c.k8sClient.DynamicClient.Resource(resource).Get(ctx, actual.GetName(), metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("confirm ValidationRequest %s: %w", actual.GetName(), err)
	}

	phase, _, err := unstructured.NestedString(latest.Object, "status", "phase")
	if err != nil {
		return fmt.Errorf("confirm validation phase: %w", err)
	}

	if recoveryID(latest) != recoveryID(actual) ||
		latest.GetUID() != actual.GetUID() || !latest.GetDeletionTimestamp().IsZero() || phase == "Failed" {
		return fmt.Errorf("ValidationRequest %s changed during handoff; keeping quarantine", actual.GetName())
	}

	if !reflect.DeepEqual(latest.Object["spec"], actual.Object["spec"]) ||
		!reflect.DeepEqual(latest.GetOwnerReferences(), actual.GetOwnerReferences()) {
		return fmt.Errorf("ValidationRequest %s identity or spec changed; keeping quarantine", actual.GetName())
	}

	return nil
}

func (c *ValidationClient) validationCleanupGuard(request *unstructured.Unstructured) informer.NodeCleanupGuard {
	snapshot := request.DeepCopy()

	return func(ctx context.Context, node *corev1.Node) error {
		err := c.checkValidationCleanup(ctx, snapshot, node)
		if err != nil {
			return errors.Join(common.ErrValidationHandoffPending, err)
		}

		return nil
	}
}

func (c *ValidationClient) checkValidationCleanup(ctx context.Context,
	request *unstructured.Unstructured, node *corev1.Node) error {
	if uid := validationNodeUID(request, node.Name); uid == "" || uid != node.UID {
		return fmt.Errorf("validation node %s identity changed", node.Name)
	}

	_, entry, err := validationRequestHold(request)
	if err != nil {
		return err
	}

	phase, _, err := unstructured.NestedString(request.Object, "status", "phase")
	if err != nil {
		return fmt.Errorf("read validation phase: %w", err)
	}

	if err := checkValidationSession(node.Annotations[annotationutil.ValidationSessionKey], entry,
		phase == "Succeeded"); err != nil {
		return err
	}

	return c.confirmValidationRequest(ctx, request)
}

func validationRequestHold(actual *unstructured.Unstructured) ([]string, annotationutil.ValidationSessionEntry, error) {
	entry := annotationutil.ValidationSessionEntry{Name: actual.GetName()}

	tests, _, err := unstructured.NestedStringSlice(actual.Object, "spec", "tests")
	if err != nil {
		return nil, entry, fmt.Errorf("read ValidationRequest tests: %w", err)
	}

	nodes, _, err := unstructured.NestedSlice(actual.Object, "spec", "nodes")
	if err != nil {
		return nil, entry, fmt.Errorf("read ValidationRequest nodes: %w", err)
	}

	if len(nodes) == 0 {
		return nil, entry, fmt.Errorf("ValidationRequest %s has no nodes; keeping quarantine", actual.GetName())
	}

	entry.Tests = tests
	names := make([]string, 0, len(nodes))

	for _, item := range nodes {
		node, ok := item.(map[string]interface{})
		if !ok {
			return nil, entry, fmt.Errorf("invalid node in ValidationRequest %s", actual.GetName())
		}

		name, _, err := unstructured.NestedString(node, "name")
		if err != nil || name == "" {
			return nil, entry, fmt.Errorf("invalid node name in ValidationRequest %s", actual.GetName())
		}

		names = append(names, name)
	}

	return names, entry, nil
}

func checkValidationRequestOwner(requested, actual *unstructured.Unstructured, nodes []string) error {
	for _, owner := range requested.GetOwnerReferences() {
		if owner.Kind != "Node" || owner.APIVersion != "v1" {
			continue
		}

		if validationNodeUID(actual, owner.Name) != owner.UID || !slices.Contains(nodes, owner.Name) {
			return fmt.Errorf("ValidationRequest %s belongs to another node; keeping quarantine", actual.GetName())
		}
	}

	return nil
}

func validationNodeUID(request *unstructured.Unstructured, name string) types.UID {
	for _, owner := range request.GetOwnerReferences() {
		if owner.Kind == "Node" && owner.APIVersion == "v1" && owner.Name == name {
			return owner.UID
		}
	}

	return ""
}

func recoveryID(obj *unstructured.Unstructured) string {
	return obj.GetAnnotations()[common.ValidationRecoveryEventID]
}
