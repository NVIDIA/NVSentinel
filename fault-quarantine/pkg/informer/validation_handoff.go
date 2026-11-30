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

package informer

import (
	"context"
	"fmt"
	"slices"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"

	annotationutil "github.com/nvidia/nvsentinel/commons/pkg/annotation"
	"github.com/nvidia/nvsentinel/commons/pkg/kubeclient"
)

// registerValidationRequestHold runs while FQ still owns the quarantine hold.
// A successful return permits the caller to clear quarantine without leaving a gap in validation-session.
func (c *FaultQuarantineClient) registerValidationRequestHold(ctx context.Context,
	requested, actual *unstructured.Unstructured) error {
	if !actual.GetDeletionTimestamp().IsZero() {
		return fmt.Errorf("ValidationRequest %s is being deleted; keeping quarantine", actual.GetName())
	}

	phase, _, err := unstructured.NestedString(actual.Object, "status", "phase")
	if err != nil {
		return fmt.Errorf("read ValidationRequest phase: %w", err)
	}

	if phase == "Succeeded" || phase == "Failed" {
		return fmt.Errorf("ValidationRequest %s is already %s; keeping quarantine", actual.GetName(), phase)
	}

	names, entry, err := validationRequestHold(actual)
	if err != nil {
		return err
	}

	if err := checkValidationRequestOwner(requested, actual, names); err != nil {
		return err
	}

	for _, name := range names {
		if err := c.registerNodeValidationHold(ctx, name, validationNodeUID(actual, name), entry); err != nil {
			return fmt.Errorf("register ValidationRequest %s on node %s: %w", actual.GetName(), name, err)
		}
	}

	return nil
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

func (c *FaultQuarantineClient) registerNodeValidationHold(ctx context.Context, name string, uid types.UID,
	entry annotationutil.ValidationSessionEntry) error {
	nodes := c.Clientset.CoreV1().Nodes()

	return kubeclient.RetryNodePatch(func() error {
		node, err := nodes.Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return err
		}

		if uid != "" && node.UID != uid {
			return fmt.Errorf("node %s was replaced; keeping quarantine", name)
		}

		current := node.Annotations[annotationutil.ValidationSessionKey]

		value, err := annotationutil.EnsureValidationSessionEntry(current, entry)
		if err != nil {
			return err
		}

		if value == current {
			return nil
		}

		if node.Annotations == nil {
			node.Annotations = map[string]string{}
		}

		node.Annotations[annotationutil.ValidationSessionKey] = value
		_, err = nodes.Update(ctx, node, metav1.UpdateOptions{})

		return err
	})
}
