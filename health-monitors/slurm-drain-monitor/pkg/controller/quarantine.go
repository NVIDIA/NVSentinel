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
	"encoding/json"
	"fmt"
	"slices"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/nvidia/nvsentinel/commons/pkg/annotation"
	pb "github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/health-monitors/slurm-drain-monitor/pkg/parser"
	"github.com/nvidia/nvsentinel/health-monitors/slurm-drain-monitor/pkg/publisher"
)

// Node annotations that fault-quarantine writes. The names must match fault-quarantine/pkg/common.
const (
	quarantineAnnotationKey       = "quarantineHealthEvent"
	quarantineDryRunAnnotationKey = "quarantineHealthEventDryRun"
)

// quarantineHoldsDrain reports whether fault-quarantine holds the node for a drain that this monitor reported for
// the pod. A quarantine recorded in dry run holds nothing, because no component acts on it.
func (r *DrainReconciler) quarantineHoldsDrain(
	ctx context.Context, nodeName, podKey string, reasons []parser.MatchedReason,
) (bool, error) {
	if nodeName == "" {
		return false, nil
	}

	node := &metav1.PartialObjectMetadata{}
	node.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("Node"))

	if err := r.nodeReader.Get(ctx, client.ObjectKey{Name: nodeName}, node); err != nil {
		if client.IgnoreNotFound(err) == nil {
			return false, nil
		}

		return false, fmt.Errorf("failed to get node %s: %w", nodeName, err)
	}

	value := node.Annotations[quarantineAnnotationKey]
	if _, dryRun := node.Annotations[quarantineDryRunAnnotationKey]; dryRun || annotation.IsEmptyValue(value) {
		return false, nil
	}

	var held []*pb.HealthEvent
	if err := json.Unmarshal([]byte(value), &held); err != nil {
		return false, fmt.Errorf("failed to parse the quarantine annotation of node %s: %w", nodeName, err)
	}

	return slices.ContainsFunc(held, func(event *pb.HealthEvent) bool {
		return isDrainEvent(event, podKey, reasons)
	}), nil
}

// isDrainEvent reports whether this monitor published the event for the pod and one of the reasons.
func isDrainEvent(event *pb.HealthEvent, podKey string, reasons []parser.MatchedReason) bool {
	return event.GetAgent() == publisher.AgentName &&
		slices.ContainsFunc(reasons, func(reason parser.MatchedReason) bool {
			return reason.CheckName == event.GetCheckName()
		}) &&
		slices.ContainsFunc(event.GetEntitiesImpacted(), func(entity *pb.Entity) bool {
			return entity.GetEntityType() == publisher.PodEntityType && entity.GetEntityValue() == podKey
		})
}
