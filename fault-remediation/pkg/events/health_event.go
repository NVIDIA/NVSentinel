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

package events

import (
	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/annotation"
)

// HealthEventDoc represents health event data with JSON "_id" tag for document-based storage.
type HealthEventDoc struct {
	ID                          string `json:"_id"`
	model.HealthEventWithStatus `json:",inline"`

	// RequestName, when set, replaces the metadata.name that the maintenance template renders. Only Kubernetes mode
	// sets it, to the name that the remediation record keeps (ADR-067).
	RequestName string `json:"-"`

	// Action is the remediation action that the reconciler selected for the event. Everything that acts on the
	// event reads it through ActionName.
	Action string `json:"-"`

	// RuleSet is the rule set that selected Action, empty when no rule set selected it. A rule set's action wins over
	// an escalation ladder.
	RuleSet string `json:"-"`

	// Escalation is the tier of the fault's escalation ladder that the event starts or repeats, nil for an event that
	// is not on a ladder.
	Escalation *annotation.EscalationTier `json:"-"`

	// Escalated is true when the event moves its fault to the next tier of its ladder. The attempt cap does not count
	// such a tier.
	Escalated bool `json:"-"`
}

// ActionName returns Action, or SelectedAction of the event when Action is empty.
func (d *HealthEventDoc) ActionName() string {
	if d.Action != "" {
		return d.Action
	}

	return SelectedAction(d.HealthEvent, d.HealthEventStatus.GetRemediationDecision().GetAction())
}

// SelectedAction returns the remediation action of an event. A recorded action always wins, so a decided event keeps
// its action. With no recorded action, it is the action of the event.
func SelectedAction(healthEvent *protos.HealthEvent, recordedAction string) string {
	if recordedAction != "" {
		return recordedAction
	}

	return model.GetEffectiveActionName(healthEvent)
}

// HealthEventData represents health event data with string ID for compatibility
type HealthEventData struct {
	ID                          string `bson:"_id,omitempty"`
	model.HealthEventWithStatus `bson:",inline"`

	// RequestName is the RequestName of HealthEventDoc.
	RequestName string `bson:"-"`

	// Action is the remediation action of the event (HealthEventDoc.ActionName). Empty means the action of
	// the event.
	Action string `bson:"-"`

	// Escalation is HealthEventDoc.Escalation.
	Escalation *annotation.EscalationTier `bson:"-"`
}
