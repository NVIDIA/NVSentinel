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

package crstatus

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/nvidia/nvsentinel/fault-remediation/pkg/config"
)

type CRStatusChecker struct {
	client             client.Client
	remediationActions map[string]config.MaintenanceResource
	dryRun             bool
}

type CRState string

// EquivalenceGroupAnnotationKey is the maintenance CR annotation that names the equivalence group the CR remediates.
// Earlier versions wrote it on each Janitor GPUReset, because they named a CR after the node and the event only, so a
// later GPUReset could take the name of a deleted one for another device. The name of a CR now includes the hash of
// its target, and fault-remediation writes no marker. It still reads the marker of a GPUReset that an earlier version
// created. Remove this reading in a later release.
const EquivalenceGroupAnnotationKey = "nvsentinel.nvidia.com/equivalence-group"

// JanitorGPUReset is the Janitor GPUReset, the only kind that earlier versions marked with the equivalence group.
var JanitorGPUReset = schema.GroupKind{Group: "janitor.dgxc.nvidia.com", Kind: "GPUReset"}

const (
	CRStateNotFound   CRState = "NotFound"
	CRStateInProgress CRState = "InProgress"
	CRStateSucceeded  CRState = "Succeeded"
	CRStateFailed     CRState = "Failed"
)

func NewCRStatusChecker(
	client client.Client,
	remediationActions map[string]config.MaintenanceResource,
	dryRun bool,
) *CRStatusChecker {
	return &CRStatusChecker{
		client:             client,
		remediationActions: remediationActions,
		dryRun:             dryRun,
	}
}

// GetCRState returns the state of the maintenance CR that the node annotation records for group. A CR that does not
// exist is CRStateNotFound. A Janitor GPUReset whose equivalence group marker names another group is also
// CRStateNotFound: an earlier version named the CR after the node and the event ID only, so the recorded CR was deleted
// and a CR for another group took its name. A GPUReset without a marker, and a CR of any other kind, is accepted for
// any group.
// Any other read error is returned, because it says nothing about the CR: treating it as missing would let a second
// CR be created for the node, and treating it as in progress would report the node as remediated.
func (c *CRStatusChecker) GetCRState(ctx context.Context, actionName, crName, group string) (CRState, error) {
	state, _, err := c.GetCRResult(ctx, actionName, crName, group)

	return state, err
}

// GetCRResult is GetCRState that also returns the lastTransitionTime of the complete condition of a CR that finished.
func (c *CRStatusChecker) GetCRResult(ctx context.Context, actionName, crName, group string) (CRState, time.Time,
	error) {
	resource, exists := c.remediationActions[actionName]
	if !exists {
		slog.ErrorContext(ctx, "No remediation configuration found for action", "action", actionName)
		return CRStateNotFound, time.Time{}, nil
	}

	if c.dryRun {
		slog.InfoContext(ctx, "DRY-RUN: CR doesn't exist (dry-run mode)", "crName", crName, "action", actionName)
		return CRStateNotFound, time.Time{}, nil
	}

	gvk := schema.GroupVersionKind{
		Group:   resource.ApiGroup,
		Version: resource.Version,
		Kind:    resource.Kind,
	}

	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(gvk)

	key := client.ObjectKey{Name: crName, Namespace: resource.Namespace}

	if err := c.client.Get(ctx, key, obj); err != nil {
		if apierrors.IsNotFound(err) {
			slog.InfoContext(ctx, "CR not found, allowing create", "crName", crName, "gvk", gvk.String())
			return CRStateNotFound, time.Time{}, nil
		}

		return "", time.Time{}, fmt.Errorf("failed to get %s %s: %w", gvk.Kind, crName, err)
	}

	markedGroup := obj.GetAnnotations()[EquivalenceGroupAnnotationKey]
	if gvk.GroupKind() == JanitorGPUReset && markedGroup != "" && markedGroup != group {
		slog.InfoContext(ctx, "CR now serves another equivalence group, ignoring the recorded reference",
			"crName", crName, "group", group, "crGroup", markedGroup)

		return CRStateNotFound, time.Time{}, nil
	}

	state, finishedAt := c.checkCondition(obj, resource)

	return state, finishedAt, nil
}

func (c *CRStatusChecker) checkCondition(obj *unstructured.Unstructured,
	resource config.MaintenanceResource) (CRState, time.Time) {
	status, found, err := unstructured.NestedMap(obj.Object, "status")
	if err != nil || !found {
		return CRStateInProgress, time.Time{}
	}

	conditions, found, err := unstructured.NestedSlice(status, "conditions")
	if err != nil || !found {
		return CRStateInProgress, time.Time{}
	}

	conditionStatus, transitionedAt := c.findCondition(conditions, resource.CompleteConditionType)

	switch conditionStatus {
	case "True":
		return CRStateSucceeded, transitionedAt
	case "False":
		return CRStateFailed, transitionedAt
	default:
		return CRStateInProgress, time.Time{}
	}
}

// findCondition returns the status and the lastTransitionTime of the condition of the type. The time is zero when the
// condition has none, or one that is not RFC 3339.
func (c *CRStatusChecker) findCondition(conditions []any, completeConditionType string) (string, time.Time) {
	for _, cond := range conditions {
		condition, ok := cond.(map[string]any)
		if !ok {
			continue
		}

		condType, _ := condition["type"].(string)
		if condType == completeConditionType {
			condStatus, _ := condition["status"].(string)
			transition, _ := condition["lastTransitionTime"].(string)
			transitionedAt, _ := time.Parse(time.RFC3339, transition)

			return condStatus, transitionedAt
		}
	}

	return "", time.Time{}
}
