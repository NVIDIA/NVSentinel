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
	"errors"
	"fmt"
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
	// MetadataTargetNodeUID restricts a report to the selected Node instance. A different
	// Node with the same name must not receive the fault or clear.
	MetadataTargetNodeUID = "targetNodeUID"
	// MetadataForcePublish set to "true" makes the platform connector write this repeat of an open fault,
	// once for each fault on each monitor connection.
	MetadataForcePublish = "forcePublish"
	// MetadataDetailEntities lists the entity types that are not part of the identity of the fault. Database
	// mode also leaves them out when it matches a recovery to a fault (ADR-085, NamesIdentity).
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
	// RecordID is the ID of the stored record: the MongoDB _id as hex, or the PostgreSQL id. The event processors
	// of store-client set it. It is not part of the document.
	RecordID string `bson:"-" json:"-"`
}

// GetEffectiveActionName returns the action name to use for remediation routing.
// For built-in actions, returns the enum string (e.g., "RESTART_BM").
// For CUSTOM actions, returns the customRecommendedAction string.
// For USE_ESCALATION_LADDER, returns the first entry of escalationActions.
func GetEffectiveActionName(he *protos.HealthEvent) string {
	action := he.GetRecommendedAction()
	if action == protos.RecommendedAction_CUSTOM {
		return he.GetCustomRecommendedAction()
	}

	if action == protos.RecommendedAction_USE_ESCALATION_LADDER {
		if first, ok := firstEscalationAction(he); ok {
			return first
		}
	}

	return action.String()
}

// GetEffectiveCustomAction returns the customRecommendedAction of the event's action. For an escalation ladder whose
// first tier is a custom action, it is the name of that action. Otherwise it is customRecommendedAction as sent.
func GetEffectiveCustomAction(he *protos.HealthEvent) string {
	if he.GetRecommendedAction() == protos.RecommendedAction_USE_ESCALATION_LADDER &&
		GetEffectiveAction(he) == protos.RecommendedAction_CUSTOM {
		return GetEffectiveActionName(he)
	}

	return he.GetCustomRecommendedAction()
}

// GetEffectiveAction returns the action of the event as a RecommendedAction. For USE_ESCALATION_LADDER, it
// is the first entry of escalationActions: its RecommendedAction value, or CUSTOM for the name of a custom
// action. An event with USE_ESCALATION_LADDER and no entries keeps USE_ESCALATION_LADDER, which no component
// has an action for.
func GetEffectiveAction(he *protos.HealthEvent) protos.RecommendedAction {
	if he.GetRecommendedAction() != protos.RecommendedAction_USE_ESCALATION_LADDER {
		return he.GetRecommendedAction()
	}

	first, ok := firstEscalationAction(he)
	if !ok {
		return protos.RecommendedAction_USE_ESCALATION_LADDER
	}

	if value, ok := protos.RecommendedAction_value[first]; ok {
		return protos.RecommendedAction(value)
	}

	return protos.RecommendedAction_CUSTOM
}

// ValidateEscalationActions checks that recommendedAction and escalationActions agree. USE_ESCALATION_LADDER needs
// at least one entry, and any other action needs none. ValidateEscalationLadder checks the entries.
func ValidateEscalationActions(he *protos.HealthEvent) error {
	actions := he.GetEscalationActions()

	if he.GetRecommendedAction() != protos.RecommendedAction_USE_ESCALATION_LADDER {
		if len(actions) > 0 {
			return fmt.Errorf("escalationActions is set but recommendedAction is %s, not USE_ESCALATION_LADDER",
				he.GetRecommendedAction())
		}

		return nil
	}

	return ValidateEscalationLadder(actions)
}

// ValidateEscalationLadder checks the entries of a ladder. It needs at least one entry. Each entry names a
// RecommendedAction value that is an action, or a custom action. NONE, CUSTOM, UNKNOWN and USE_ESCALATION_LADDER
// are not actions, so they cannot be entries.
func ValidateEscalationLadder(actions []string) error {
	if len(actions) == 0 {
		return errors.New("recommendedAction is USE_ESCALATION_LADDER but escalationActions is empty")
	}

	for i, action := range actions {
		switch action {
		case "":
			return fmt.Errorf("escalationActions entry %d is empty", i)
		case protos.RecommendedAction_NONE.String(), protos.RecommendedAction_CUSTOM.String(),
			protos.RecommendedAction_UNKNOWN.String(), protos.RecommendedAction_USE_ESCALATION_LADDER.String():
			return fmt.Errorf("escalationActions entry %d is %s, which is not an action", i, action)
		}
	}

	return nil
}

func firstEscalationAction(he *protos.HealthEvent) (string, bool) {
	actions := he.GetEscalationActions()
	if len(actions) == 0 {
		return "", false
	}

	return actions[0], true
}
