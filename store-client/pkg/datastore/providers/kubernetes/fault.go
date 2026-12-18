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

package kubernetes

import (
	"cmp"
	"slices"
	"strconv"
	"strings"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/store-client/api/v1alpha1"
)

// This file holds two rules of the HealthEvent data model that the connector follows. The comments of the
// proto define them. The first rule tells which events report the same fault. The second rule tells which
// faults a healthy event clears. No rule here knows a monitor, a check, an entity type or an error code. A
// monitor marks an event that needs other treatment with the metadata keys forcePublish, detailEntities and
// keepMetadata.

// checkID is the check entry of a health event. Its fields are part of the identity of each fault.
type checkID struct {
	agent, check, componentClass string
	version                      int64
}

func checkOf(e *protos.HealthEvent) checkID {
	return checkID{
		agent: e.GetAgent(), check: e.GetCheckName(), componentClass: e.GetComponentClass(),
		version: int64(e.GetVersion()),
	}
}

func (c checkID) entry() v1alpha1.CheckEntry {
	return v1alpha1.CheckEntry{Agent: c.agent, Check: c.check, ComponentClass: c.componentClass, Version: c.version}
}

// listed returns the items of a metadata key that lists items, separated by commas.
func listed(e *protos.HealthEvent, key string) []string {
	var items []string

	for item := range strings.SplitSeq(e.GetMetadata()[key], ",") {
		if item = strings.TrimSpace(item); item != "" {
			items = append(items, item)
		}
	}

	return items
}

// forcePublish reports whether the monitor asks for this repeat of an open fault to be written.
func forcePublish(e *protos.HealthEvent) bool {
	return e.GetMetadata()[model.MetadataForcePublish] == "true"
}

// identityEntities returns the identity entities of unhealthy event e, in the order of e and without repeats.
// They are the entities of e, except the types that its detailEntities key lists. It keeps the first
// MaxEntities of them.
func identityEntities(e *protos.HealthEvent) []v1alpha1.Entity {
	detail := listed(e, model.MetadataDetailEntities)

	var entities []v1alpha1.Entity

	for _, impacted := range e.GetEntitiesImpacted() {
		entity := v1alpha1.Entity{Type: impacted.GetEntityType(), Value: impacted.GetEntityValue()}
		if slices.Contains(detail, entity.Type) || slices.Contains(entities, entity) {
			continue
		}

		if entities = append(entities, entity); len(entities) == v1alpha1.MaxEntities {
			break
		}
	}

	return entities
}

// sameEntities reports whether two lists of identity entities, each without repeats, hold the same
// entities in any order.
func sameEntities(a, b []v1alpha1.Entity) bool {
	if len(a) != len(b) {
		return false
	}

	for _, entity := range a {
		if !slices.Contains(b, entity) {
			return false
		}
	}

	return true
}

// errorCodes returns the error codes of unhealthy event e, without repeats. The event gives one fault for each
// code. When e has no error code, errorCodes returns one empty code, for one fault.
func errorCodes(e *protos.HealthEvent) []string {
	var codes []string

	for _, code := range e.GetErrorCode() {
		if !slices.Contains(codes, code) {
			codes = append(codes, code)
		}
	}

	if len(codes) == 0 {
		return []string{""}
	}

	return codes
}

// clears reports whether healthy event h clears an open fault of the same check entry, which has the given
// error code and identity entities. All of these must be true:
//   - h has the error code of the fault, or no error code;
//   - h has no entities, or it names each identity entity of the fault. The entities of the types that h
//     lists in detailEntities do not count. When h has entities, at least one entity of a type that
//     detailEntities does not list must match.
//
// So only a healthy event with no entities clears a fault with no entities.
func clears(h *protos.HealthEvent, code string, entities []v1alpha1.Entity) bool {
	if len(h.GetErrorCode()) > 0 && !slices.Contains(h.GetErrorCode(), code) {
		return false
	}

	if len(h.GetEntitiesImpacted()) == 0 {
		return true
	}

	detail := listed(h, model.MetadataDetailEntities)
	matched := false

	for _, entity := range entities {
		if slices.Contains(detail, entity.Type) {
			continue
		}

		if !names(h, entity) {
			return false
		}

		matched = true
	}

	return matched
}

// names reports whether event e lists entity.
func names(e *protos.HealthEvent, entity v1alpha1.Entity) bool {
	return slices.ContainsFunc(e.GetEntitiesImpacted(), func(impacted *protos.Entity) bool {
		return impacted.GetEntityType() == entity.Type && impacted.GetEntityValue() == entity.Value
	})
}

// stored reports whether the connector stores the faults of an unhealthy event: each stored fault is
// fatal or sets quarantineOverrides.force.
func stored(e *protos.HealthEvent) bool {
	return e.GetIsFatal() || e.GetQuarantineOverrides().GetForce()
}

// faultOf returns the fields that unhealthy event e gives the fault with error code code, except seq. It uses
// now in place of a missing generatedTimestamp, and in place of one that the API server rejects. The API
// server rejects the zero time of Go, which MicroTime writes as null, and a time outside the years 1 to 9999.
// A rejected time fails the whole write of the node, with all of its faults.
func faultOf(e *protos.HealthEvent, code string, now time.Time) v1alpha1.Fault {
	generated := now
	if ts := e.GetGeneratedTimestamp(); ts.IsValid() && !ts.AsTime().IsZero() {
		generated = ts.AsTime()
	}

	return v1alpha1.Fault{
		ErrorCode:               code,
		IsFatal:                 e.GetIsFatal(),
		RecommendedAction:       e.GetRecommendedAction().String(),
		CustomRecommendedAction: e.GetCustomRecommendedAction(),
		EscalationActions:       slices.Clone(e.GetEscalationActions()),
		QuarantineOverrides:     overridesOf(e.GetQuarantineOverrides()),
		DrainOverrides:          overridesOf(e.GetDrainOverrides()),
		Attributes:              keptMetadata(e),
		GeneratedTimestamp:      metav1.NewMicroTime(generated),
	}
}

func overridesOf(o *protos.BehaviourOverrides) *v1alpha1.BehaviourOverrides {
	if !o.GetForce() && !o.GetSkip() {
		return nil
	}

	return &v1alpha1.BehaviourOverrides{Force: o.GetForce(), Skip: o.GetSkip()}
}

// keptMetadata returns the metadata keys that the event lists in its keepMetadata key.
func keptMetadata(e *protos.HealthEvent) map[string]string {
	var kept map[string]string

	for _, key := range listed(e, model.MetadataKeepMetadata) {
		if value, ok := e.GetMetadata()[key]; ok {
			if kept == nil {
				kept = map[string]string{}
			}

			kept[key] = value
		}
	}

	return kept
}

// changes reports whether next changes open fault: it makes the fault fatal, or it changes its action, its
// escalation ladder or its override flags. A change of only the kept metadata or the time is no change.
func changes(open, next v1alpha1.Fault) bool {
	return (next.IsFatal && !open.IsFatal) ||
		next.RecommendedAction != open.RecommendedAction ||
		next.CustomRecommendedAction != open.CustomRecommendedAction ||
		!slices.Equal(next.EscalationActions, open.EscalationActions) ||
		!equalOverrides(next.QuarantineOverrides, open.QuarantineOverrides) ||
		!equalOverrides(next.DrainOverrides, open.DrainOverrides)
}

// equalOverrides reports whether a and b set the same override flags. A nil value sets no flag. So does a stored
// object that holds only fields of a newer release.
func equalOverrides(a, b *v1alpha1.BehaviourOverrides) bool {
	var none v1alpha1.BehaviourOverrides

	return *cmp.Or(a, &none) == *cmp.Or(b, &none)
}

// key identifies one fault of a node. The order of the entities does not change it.
func key(node string, check checkID, entities []v1alpha1.Entity, code string) string {
	sorted := slices.Clone(entities)
	slices.SortFunc(sorted, func(a, b v1alpha1.Entity) int {
		return cmp.Or(strings.Compare(a.Type, b.Type), strings.Compare(a.Value, b.Value))
	})

	var b strings.Builder

	for _, part := range []string{node, check.agent, check.check, check.componentClass,
		strconv.FormatInt(check.version, 10), code} {
		b.WriteString(strconv.Quote(part))
	}

	for _, entity := range sorted {
		b.WriteString(strconv.Quote(entity.Type) + strconv.Quote(entity.Value))
	}

	return b.String()
}
