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
	"testing"

	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
)

func TestNamesIdentity_LeavesOutDetailEntities(t *testing.T) {
	e := func(typ, value string) *protos.Entity { return &protos.Entity{EntityType: typ, EntityValue: value} }
	fault := &protos.HealthEvent{
		EntitiesImpacted: []*protos.Entity{e("PCI", "p"), e("GPU_UUID", "A"), e("GPC", "0"), e("TPC", "1")},
		Metadata:         map[string]string{MetadataDetailEntities: " GPC, TPC ,"},
	}

	if got := DetailEntityTypes(fault); !slices.Equal(got, []string{"GPC", "TPC"}) {
		t.Fatalf("DetailEntityTypes = %v", got)
	}

	identity := IdentityEntities(fault.GetEntitiesImpacted(), DetailEntityTypes(fault))
	if len(identity) != 2 || identity[0].GetEntityType() != "PCI" || identity[1].GetEntityType() != "GPU_UUID" {
		t.Fatalf("IdentityEntities = %v", identity)
	}

	for _, tc := range []struct {
		name     string
		entities []*protos.Entity
		identity []*protos.Entity
		want     bool
	}{
		{"the identity", []*protos.Entity{e("PCI", "p"), e("GPU_UUID", "A")}, identity, true},
		{"the identity and more", []*protos.Entity{e("PCI", "p"), e("GPU_UUID", "A"), e("SM", "0")}, identity, true},
		{"without the GPU UUID", []*protos.Entity{e("PCI", "p")}, identity, false},
		{"another GPU", []*protos.Entity{e("PCI", "q"), e("GPU_UUID", "B")}, identity, false},
		{"a fault without identity entities", []*protos.Entity{e("GPC", "0")}, nil, false},
	} {
		if got := NamesIdentity(tc.entities, tc.identity); got != tc.want {
			t.Errorf("%s: NamesIdentity = %v, want %v", tc.name, got, tc.want)
		}
	}
}
