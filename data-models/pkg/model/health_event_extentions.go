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

package model

import (
	"time"

	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
)

type Status string

const (
	StatusNotStarted Status = "NotStarted"
	StatusInProgress Status = "InProgress"
	StatusFailed     Status = "Failed"
	StatusSucceeded  Status = "Succeeded"
	AlreadyDrained   Status = "AlreadyDrained"
	// Stopped means a stop rule set matched. node-drainer did not drain, and
	// fault-remediation does not start. It is different from AlreadyDrained.
	Stopped Status = "Stopped"
)

const (
	UnQuarantined      Status = "UnQuarantined"
	Quarantined        Status = "Quarantined"
	AlreadyQuarantined Status = "AlreadyQuarantined"
	Cancelled          Status = "Cancelled"
)

// Drain method names recorded on HealthEventStatus.drainDecision.
// BuiltIn is the eviction node-drainer does itself. Custom is the custom drain CR.
const (
	DrainMethodBuiltIn = "BuiltIn"
	DrainMethodCustom  = "Custom"
)

// Metadata keys that a health monitor sets on an event that the platform connector must treat in another
// way in Kubernetes mode (ADR-067). In database mode, no component acts on these keys. The datastore keeps
// them with the other metadata. A key that lists items separates them with commas.
const (
	// MetadataForcePublish set to "true" makes the platform connector write this repeat of an open fault,
	// once for each fault on each monitor connection.
	MetadataForcePublish = "forcePublish"
	// MetadataDetailEntities lists the entity types that are not part of the identity of the fault.
	MetadataDetailEntities = "detailEntities"
	// MetadataKeepMetadata lists the metadata keys that the platform connector stores with the fault.
	MetadataKeepMetadata = "keepMetadata"
)

// CustomDrainNodeSelectorRuleSet is the rule set name ADR-064 gives to a drain
// selected by the deprecated customDrain.nodeSelector. Recording it now keeps
// the stored name the same when that selector becomes a real rule set.
const CustomDrainNodeSelectorRuleSet = "custom-drain-node-selector"

type HealthEventWithStatus struct {
	CreatedAt         time.Time                 `bson:"createdAt"`
	HealthEvent       *protos.HealthEvent       `bson:"healthevent,omitempty"`
	HealthEventStatus *protos.HealthEventStatus `bson:"healtheventstatus"`
}

// GetEffectiveActionName returns the action name to use for remediation routing.
// For built-in actions, returns the enum string (e.g., "RESTART_BM").
// For CUSTOM actions, returns the customRecommendedAction string.
func GetEffectiveActionName(he *protos.HealthEvent) string {
	if he.RecommendedAction == protos.RecommendedAction_CUSTOM {
		return he.CustomRecommendedAction
	}

	return he.RecommendedAction.String()
}
