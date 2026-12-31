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

package model

import (
	"slices"
	"strings"

	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
)

// DetailEntityTypes returns the entity types that e lists in its detailEntities metadata key (ADR-067).
func DetailEntityTypes(e *protos.HealthEvent) []string {
	var types []string

	for item := range strings.SplitSeq(e.GetMetadata()[MetadataDetailEntities], ",") {
		if item = strings.TrimSpace(item); item != "" {
			types = append(types, item)
		}
	}

	return types
}

// IdentityEntities returns the entities of a fault that are part of its identity: entities, except those of a
// type in detail.
func IdentityEntities(entities []*protos.Entity, detail []string) []*protos.Entity {
	var identity []*protos.Entity

	for _, entity := range entities {
		if !slices.Contains(detail, entity.GetEntityType()) {
			identity = append(identity, entity)
		}
	}

	return identity
}

// NamesIdentity reports whether entities, the entities of a healthy event, name each identity entity of a
// fault, and the fault has one. This is the rule by which a healthy event with entities clears a fault
// (ADR-085). Other entities of the healthy event do not matter.
func NamesIdentity(entities, identity []*protos.Entity) bool {
	if len(identity) == 0 {
		return false
	}

	for _, want := range identity {
		if !slices.ContainsFunc(entities, func(e *protos.Entity) bool {
			return e.GetEntityType() == want.GetEntityType() && e.GetEntityValue() == want.GetEntityValue()
		}) {
			return false
		}
	}

	return true
}
