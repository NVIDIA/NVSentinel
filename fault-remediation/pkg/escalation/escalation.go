// Copyright (c) 2026, NVIDIA CORPORATION.  All rights reserved.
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

// Package escalation reads the escalation ladder of a health event (ADR-083): the key of its fault, and the tiers
// that fault-remediation can run.
package escalation

import (
	"cmp"
	"encoding/json"
	"slices"

	"google.golang.org/protobuf/proto"

	"github.com/nvidia/nvsentinel/commons/pkg/eventutil"
	"github.com/nvidia/nvsentinel/commons/pkg/managed"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/config"
)

// The reasons for which Filter drops a tier.
const (
	// DropUnsupported is a tier whose action has no maintenance.actions entry.
	DropUnsupported = "unsupported_action"
	// DropOtherDevice is a device tier that repairs another kind of device than the tier before it.
	DropOtherDevice = "other_device"
	// DropAfterHandoff is a tier after a handoff tier, which ends the ladder.
	DropAfterHandoff = "after_handoff"
)

// contactSupport is the handoff tier that has no maintenance.actions entry.
var contactSupport = protos.RecommendedAction_CONTACT_SUPPORT.String()

// Ladder returns the escalation ladder of the event, or nil when the event has none.
func Ladder(he *protos.HealthEvent) []string {
	if he.GetRecommendedAction() != protos.RecommendedAction_USE_ESCALATION_LADDER {
		return nil
	}

	return he.GetEscalationActions()
}

// Key returns the key of the fault of the event: its component class, check, entities and error codes. It leaves out
// the agent, so a health event that lifecycle-manager publishes for the fault has the same key as the monitor's.
// Entities and error codes are sorted, so their order in the event does not change the key.
func Key(he *protos.HealthEvent) string {
	key, _ := json.Marshal(keyParts(he))

	return string(key)
}

// keyParts returns the parts of the key of the fault of the event: component class, check, entities and error codes.
func keyParts(he *protos.HealthEvent) []any {
	entities := make([][2]string, 0, len(he.GetEntitiesImpacted()))
	for _, e := range he.GetEntitiesImpacted() {
		entities = append(entities, [2]string{e.GetEntityType(), e.GetEntityValue()})
	}

	slices.SortFunc(entities, func(a, b [2]string) int {
		return cmp.Or(cmp.Compare(a[0], b[0]), cmp.Compare(a[1], b[1]))
	})

	codes := slices.Sorted(slices.Values(he.GetErrorCode()))

	return []any{he.GetComponentClass(), he.GetCheckName(), entities, codes}
}

// Clears reports whether the healthy event clears the fault with the key, as fault-quarantine clears its entries:
//   - the component class and check must be the same;
//   - a healthy event with entities must have the entities of the fault, and one with no entities clears the fault
//     for every entity of the check;
//   - a healthy event with error codes must list every error code of the fault, and one with no error code clears
//     the fault for every code.
func Clears(key string, healthy *protos.HealthEvent) bool {
	var stored []json.RawMessage
	if err := json.Unmarshal([]byte(key), &stored); err != nil || len(stored) != 4 {
		return false
	}

	parts := keyParts(healthy)

	compared := 2
	if len(healthy.GetEntitiesImpacted()) > 0 {
		compared = 3
	}

	// Marshalling strings and slices of strings does not fail.
	healthyParts, _ := json.Marshal(parts[:compared])
	storedParts, _ := json.Marshal(stored[:compared])

	if string(healthyParts) != string(storedParts) {
		return false
	}

	return clearsCodes(stored[3], healthy.GetErrorCode())
}

// clearsCodes reports whether the error codes of a healthy event clear the stored error codes of a fault: every
// stored code is listed, or the healthy event lists none. A fault with no code is cleared only by an event with none.
func clearsCodes(stored json.RawMessage, healthy []string) bool {
	if len(healthy) == 0 {
		return true
	}

	var codes []string
	if err := json.Unmarshal(stored, &codes); err != nil || len(codes) == 0 {
		return false
	}

	for _, code := range codes {
		if !slices.Contains(healthy, code) {
			return false
		}
	}

	return true
}

// Drop is a tier that Filter dropped.
type Drop struct {
	Action string
	Reason string
}

// Filter returns the tiers of the ladder that fault-remediation can run, in order, and the tiers that it drops:
//   - a tier whose action has no maintenance.actions entry, except CONTACT_SUPPORT;
//   - a device tier that repairs another kind of device than the tier before it, or a kind of device that the fault
//     has no entity of, because every tier keeps the entities of the fault;
//   - each tier after a handoff tier.
//
// A full-node tier can follow any tier, and any tier can follow a full-node tier.
func Filter(he *protos.HealthEvent, ladder []string, actions map[string]config.MaintenanceResource) ([]string, []Drop) {
	var (
		tiers   []string
		drops   []Drop
		device  string
		handoff bool
	)

	for _, action := range ladder {
		resource, supported := actions[action]

		switch {
		case handoff:
			drops = append(drops, Drop{Action: action, Reason: DropAfterHandoff})
			continue
		case action == contactSupport:
		case !supported:
			drops = append(drops, Drop{Action: action, Reason: DropUnsupported})
			continue
		case resource.ImpactedEntityScope != "" && device != "" && resource.ImpactedEntityScope != device,
			!hasEntity(he, resource.ImpactedEntityScope):
			drops = append(drops, Drop{Action: action, Reason: DropOtherDevice})
			continue
		}

		tiers = append(tiers, action)
		handoff = IsHandoff(action, actions)
		device = resource.ImpactedEntityScope
	}

	return tiers, drops
}

// hasEntity reports whether the event has an entity of the scope. An empty scope is the full node, which every event
// has.
func hasEntity(he *protos.HealthEvent, scope string) bool {
	if scope == "" {
		return true
	}

	_, err := eventutil.FirstImpactedEntity(he, scope)

	return err == nil
}

// IsHandoff reports whether the action hands the node to someone else, so that no tier follows it: CONTACT_SUPPORT
// hands it to the operator, and an action that creates an ExternalRemediationRequest to an external system.
func IsHandoff(action string, actions map[string]config.MaintenanceResource) bool {
	if action == contactSupport {
		return true
	}

	resource, ok := actions[action]

	return ok && resource.ApiGroup == managed.ExtRRApiGroup && resource.Kind == managed.ExtRRKind
}

// TierEvent returns a copy of the event with the action of a tier in place of the ladder: the event that the
// maintenance template of the tier renders. An action that is not a RecommendedAction value is a custom action.
func TierEvent(he *protos.HealthEvent, action string) *protos.HealthEvent {
	tier, ok := proto.Clone(he).(*protos.HealthEvent)
	if !ok {
		return he
	}

	tier.EscalationActions = nil
	tier.CustomRecommendedAction = ""

	if value, builtIn := protos.RecommendedAction_value[action]; builtIn {
		tier.RecommendedAction = protos.RecommendedAction(value)
	} else {
		tier.RecommendedAction = protos.RecommendedAction_CUSTOM
		tier.CustomRecommendedAction = action
	}

	return tier
}

// Step is what fault-remediation does with a fault whose current tier did not fix it.
type Step int

// The steps that NextStep returns.
const (
	// StepNext starts the next tier.
	StepNext Step = iota
	// StepReturned runs the current tier again, because its external system gave the node back.
	StepReturned
	// StepNarrowDrain runs the current tier again, because the drain of the fault does not cover the next tier.
	StepNarrowDrain
	// StepHandoff records the next tier, CONTACT_SUPPORT, and ends the ladder.
	StepHandoff
	// StepEnd ends the ladder, because the last tier did not fix the fault.
	StepEnd
)

// NextStep returns what fault-remediation does with a fault whose tier did not fix it. tier is the current tier of
// the ladder, from 1. returned is true when the tier is an ExternalRemediationRequest that gave the node back.
// covers reports whether the drain of the fault covers an action. Both modes take the same steps, so a fault climbs
// its ladder in the same way with a database and in Kubernetes mode.
func NextStep(ladder []string, tier int, returned bool, covers func(action string) bool) Step {
	switch {
	case returned:
		return StepReturned
	case tier >= len(ladder):
		return StepEnd
	case ladder[tier] == contactSupport:
		return StepHandoff
	case !covers(ladder[tier]):
		return StepNarrowDrain
	default:
		return StepNext
	}
}
