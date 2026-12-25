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

package escalation

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/nvidia/nvsentinel/commons/pkg/managed"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/config"
)

func gpuFault(codes []string, entities ...*protos.Entity) *protos.HealthEvent {
	return &protos.HealthEvent{
		Agent:            "gpu-health-monitor",
		ComponentClass:   "GPU",
		CheckName:        "GpuXidError",
		ErrorCode:        codes,
		EntitiesImpacted: entities,
	}
}

var (
	gpu0 = &protos.Entity{EntityType: "GPU", EntityValue: "0"}
	gpu1 = &protos.Entity{EntityType: "GPU", EntityValue: "1"}
	uuid = &protos.Entity{EntityType: "GPU_UUID", EntityValue: "GPU-aaaa"}
	nic  = &protos.Entity{EntityType: "NIC", EntityValue: "mlx5_0"}
)

func TestKey(t *testing.T) {
	key := Key(gpuFault([]string{"79", "48"}, gpu0, uuid))

	assert.Equal(t, key, Key(gpuFault([]string{"48", "79"}, uuid, gpu0)), "order must not change the key")

	other := gpuFault([]string{"79", "48"}, gpu0, uuid)
	other.Agent = "lifecycle-manager"
	assert.Equal(t, key, Key(other), "the agent must not change the key")

	assert.NotEqual(t, key, Key(gpuFault([]string{"79", "48"}, gpu1, uuid)), "another entity is another fault")
	assert.NotEqual(t, key, Key(gpuFault([]string{"79"}, gpu0, uuid)), "another code is another fault")
}

func TestClears(t *testing.T) {
	key := Key(gpuFault([]string{"79"}, gpu0))

	tests := []struct {
		name    string
		healthy *protos.HealthEvent
		want    bool
	}{
		{name: "same codes", healthy: gpuFault([]string{"79"}, gpu0), want: true},
		{name: "no code", healthy: gpuFault(nil, gpu0), want: true},
		{name: "another code", healthy: gpuFault([]string{"48"}, gpu0), want: false},
		{name: "another entity", healthy: gpuFault(nil, gpu1), want: false},
		{name: "no entity", healthy: gpuFault(nil), want: true},
		{name: "no entity with the code", healthy: gpuFault([]string{"79"}), want: true},
		{name: "no entity with another code", healthy: gpuFault([]string{"48"}), want: false},
		{name: "every code and more", healthy: gpuFault([]string{"48", "79"}, gpu0), want: true},
		{name: "no entity of another check", healthy: &protos.HealthEvent{ComponentClass: "GPU", CheckName: "Other"},
			want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, Clears(key, tt.healthy))
		})
	}
}

func TestFilter(t *testing.T) {
	actions := map[string]config.MaintenanceResource{
		"COMPONENT_RESET": {ImpactedEntityScope: "GPU_UUID"},
		"NIC_RESET":       {ImpactedEntityScope: "NIC"},
		"RESTART_BM":      {},
		"EXTERNAL":        {ApiGroup: managed.ExtRRApiGroup, Kind: managed.ExtRRKind},
	}

	tests := []struct {
		name      string
		event     *protos.HealthEvent
		ladder    []string
		wantTiers []string
		wantDrops []Drop
	}{
		{
			name:      "supported ladder",
			ladder:    []string{"COMPONENT_RESET", "RESTART_BM", "CONTACT_SUPPORT"},
			wantTiers: []string{"COMPONENT_RESET", "RESTART_BM", "CONTACT_SUPPORT"},
		},
		{
			name:      "unsupported action",
			ladder:    []string{"RESTART_VM", "RESTART_BM"},
			wantTiers: []string{"RESTART_BM"},
			wantDrops: []Drop{{Action: "RESTART_VM", Reason: DropUnsupported}},
		},
		{
			name:      "device tier after a tier of another device",
			ladder:    []string{"COMPONENT_RESET", "NIC_RESET", "RESTART_BM", "NIC_RESET"},
			wantTiers: []string{"COMPONENT_RESET", "RESTART_BM", "NIC_RESET"},
			wantDrops: []Drop{{Action: "NIC_RESET", Reason: DropOtherDevice}},
		},
		{
			name:      "device tier for a device that the fault has no entity of",
			event:     gpuFault(nil, gpu0, uuid),
			ladder:    []string{"RESTART_BM", "NIC_RESET", "CONTACT_SUPPORT"},
			wantTiers: []string{"RESTART_BM", "CONTACT_SUPPORT"},
			wantDrops: []Drop{{Action: "NIC_RESET", Reason: DropOtherDevice}},
		},
		{
			name:      "tiers after a handoff",
			ladder:    []string{"EXTERNAL", "RESTART_BM", "CONTACT_SUPPORT"},
			wantTiers: []string{"EXTERNAL"},
			wantDrops: []Drop{
				{Action: "RESTART_BM", Reason: DropAfterHandoff},
				{Action: "CONTACT_SUPPORT", Reason: DropAfterHandoff},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			event := tt.event
			if event == nil {
				event = gpuFault(nil, gpu0, uuid, nic)
			}

			tiers, drops := Filter(event, tt.ladder, actions)
			assert.Equal(t, tt.wantTiers, tiers)
			assert.Equal(t, tt.wantDrops, drops)
		})
	}
}

func TestTierEvent(t *testing.T) {
	ladder := gpuFault(nil, gpu0)
	ladder.RecommendedAction = protos.RecommendedAction_USE_ESCALATION_LADDER
	ladder.EscalationActions = []string{"COMPONENT_RESET", "my-action"}

	builtIn := TierEvent(ladder, "COMPONENT_RESET")
	assert.Equal(t, protos.RecommendedAction_COMPONENT_RESET, builtIn.GetRecommendedAction())
	assert.Empty(t, builtIn.GetEscalationActions())

	custom := TierEvent(ladder, "my-action")
	assert.Equal(t, protos.RecommendedAction_CUSTOM, custom.GetRecommendedAction())
	assert.Equal(t, "my-action", custom.GetCustomRecommendedAction())

	assert.Equal(t, protos.RecommendedAction_USE_ESCALATION_LADDER, ladder.GetRecommendedAction(),
		"the event itself must not change")
}

func TestNextStep(t *testing.T) {
	ladder := []string{"COMPONENT_RESET", "RESTART_BM", "CONTACT_SUPPORT"}
	all := func(string) bool { return true }
	gpuOnly := func(action string) bool { return action == "COMPONENT_RESET" }

	tests := []struct {
		name     string
		ladder   []string
		tier     int
		returned bool
		covers   func(string) bool
		want     Step
	}{
		{name: "next tier on the same drain", ladder: ladder, tier: 1, covers: all, want: StepNext},
		{name: "next tier needs a wider drain", ladder: ladder, tier: 1, covers: gpuOnly, want: StepNarrowDrain},
		{name: "next tier is CONTACT_SUPPORT", ladder: ladder, tier: 2, covers: gpuOnly, want: StepHandoff},
		{name: "last tier", ladder: []string{"COMPONENT_RESET", "RESTART_BM"}, tier: 2, covers: all, want: StepEnd},
		{name: "external system returned the node", ladder: []string{"RESTART_VM", "EXTERNAL"}, tier: 2,
			returned: true, covers: all, want: StepReturned},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, NextStep(tt.ladder, tt.tier, tt.returned, tt.covers))
		})
	}
}
