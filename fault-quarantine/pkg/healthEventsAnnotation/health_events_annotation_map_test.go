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

package healthEventsAnnotation

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"k8s.io/apimachinery/pkg/api/validation"
)

// TestHealthEventsAnnotationMap_AddOrUpdateEvent tests adding and updating events
func TestHealthEventsAnnotationMap_AddOrUpdateEvent(t *testing.T) {
	tests := []struct {
		name          string
		events        []*protos.HealthEvent
		expectedAdded []bool
		expectedCount int
	}{
		{
			name: "single entity event",
			events: []*protos.HealthEvent{
				{
					Agent:          "gpu-health-monitor",
					ComponentClass: "GPU",
					CheckName:      "GpuXidError",
					NodeName:       "node1",
					IsFatal:        true,
					IsHealthy:      false,
					ErrorCode:      []string{"62"},
					EntitiesImpacted: []*protos.Entity{
						{EntityType: "GPU", EntityValue: "1"},
					},
				},
			},
			expectedAdded: []bool{true},
			expectedCount: 1,
		},
		{
			name: "multiple entities in single event",
			events: []*protos.HealthEvent{
				{
					Agent:          "gpu-health-monitor",
					ComponentClass: "GPU",
					CheckName:      "GpuXidError",
					NodeName:       "node1",
					IsFatal:        true,
					IsHealthy:      false,
					ErrorCode:      []string{"62"},
					EntitiesImpacted: []*protos.Entity{
						{EntityType: "GPU", EntityValue: "1"},
						{EntityType: "GPU", EntityValue: "2"},
						{EntityType: "GPU", EntityValue: "3"},
					},
				},
			},
			expectedAdded: []bool{true},
			expectedCount: 3, // Each entity tracked separately
		},
		{
			name: "duplicate event with same entity and error code should not be added",
			events: []*protos.HealthEvent{
				{
					Agent:          "gpu-health-monitor",
					ComponentClass: "GPU",
					CheckName:      "GpuXidError",
					NodeName:       "node1",
					IsFatal:        true,
					IsHealthy:      false,
					ErrorCode:      []string{"62"},
					EntitiesImpacted: []*protos.Entity{
						{EntityType: "GPU", EntityValue: "1"},
					},
				},
				{
					Agent:          "gpu-health-monitor",
					ComponentClass: "GPU",
					CheckName:      "GpuXidError",
					NodeName:       "node1",
					IsFatal:        true,
					IsHealthy:      false,
					ErrorCode:      []string{"62"}, // Same entity AND same error code
					EntitiesImpacted: []*protos.Entity{
						{EntityType: "GPU", EntityValue: "1"},
					},
				},
			},
			expectedAdded: []bool{true, false},
			expectedCount: 1,
		},
		{
			// ErrorCode is part of the identity so distinct error codes on the
			// same entity are tracked independently. This lets a later
			// cancellation event scoped to one error code clear that fault
			// without disturbing the other.
			name: "different error codes on same entity should be tracked separately",
			events: []*protos.HealthEvent{
				{
					Agent:          "gpu-health-monitor",
					ComponentClass: "GPU",
					CheckName:      "GpuXidError",
					NodeName:       "node1",
					IsFatal:        true,
					IsHealthy:      false,
					ErrorCode:      []string{"62"},
					EntitiesImpacted: []*protos.Entity{
						{EntityType: "GPU", EntityValue: "1"},
					},
				},
				{
					Agent:          "gpu-health-monitor",
					ComponentClass: "GPU",
					CheckName:      "GpuXidError",
					NodeName:       "node1",
					IsFatal:        true,
					IsHealthy:      false,
					ErrorCode:      []string{"63"},
					EntitiesImpacted: []*protos.Entity{
						{EntityType: "GPU", EntityValue: "1"},
					},
				},
			},
			expectedAdded: []bool{true, true},
			expectedCount: 2,
		},
		{
			name: "different entities should be tracked separately",
			events: []*protos.HealthEvent{
				{
					Agent:          "gpu-health-monitor",
					ComponentClass: "GPU",
					CheckName:      "GpuXidError",
					NodeName:       "node1",
					EntitiesImpacted: []*protos.Entity{
						{EntityType: "GPU", EntityValue: "1"},
					},
				},
				{
					Agent:          "gpu-health-monitor",
					ComponentClass: "GPU",
					CheckName:      "GpuXidError",
					NodeName:       "node1",
					EntitiesImpacted: []*protos.Entity{
						{EntityType: "GPU", EntityValue: "2"},
					},
				},
			},
			expectedAdded: []bool{true, true},
			expectedCount: 2,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			hem := NewHealthEventsAnnotationMap()

			for i, event := range tt.events {
				added := hem.AddOrUpdateEvent(event)
				if added != tt.expectedAdded[i] {
					t.Errorf("AddOrUpdateEvent() for event %d = %v, want %v", i, added, tt.expectedAdded[i])
				}
			}

			if count := hem.Count(); count != tt.expectedCount {
				t.Errorf("Count() = %v, want %v", count, tt.expectedCount)
			}
		})
	}
}

// TestHealthEventsAnnotationMap_AddOrUpdateEvent_RefreshesRecommendedAction
// covers escalated remediation for an already-tracked check. Matching ignores
// RecommendedAction, so AddOrUpdate must overwrite the stored event when the
// action changes or consumers retain CONTACT_SUPPORT after RESTART_BM.
func TestHealthEventsAnnotationMap_AddOrUpdateEvent_RefreshesRecommendedAction(t *testing.T) {
	hem := NewHealthEventsAnnotationMap()

	initial := &protos.HealthEvent{
		Agent:             "gpu-health-monitor",
		ComponentClass:    "GPU",
		CheckName:         "GpuDcgmConnectivityFailure",
		NodeName:          "node1",
		IsFatal:           true,
		IsHealthy:         false,
		ErrorCode:         []string{"DCGM_CONNECTIVITY_ERROR"},
		RecommendedAction: protos.RecommendedAction_CONTACT_SUPPORT,
	}
	require.True(t, hem.AddOrUpdateEvent(initial), "expected initial connectivity failure to be added")

	escalated := &protos.HealthEvent{
		Agent:             "gpu-health-monitor",
		ComponentClass:    "GPU",
		CheckName:         "GpuDcgmConnectivityFailure",
		NodeName:          "node1",
		IsFatal:           true,
		IsHealthy:         false,
		ErrorCode:         []string{"DCGM_CONNECTIVITY_ERROR"},
		RecommendedAction: protos.RecommendedAction_RESTART_BM,
		Message:           "Failed to connect to DCGM for health check on 3 consecutive cycles",
	}
	require.True(t, hem.AddOrUpdateEvent(escalated), "expected escalated RecommendedAction to refresh the stored event")

	stored, found := hem.GetEvent(escalated)
	require.True(t, found, "expected stored escalated event")
	require.Equal(t, protos.RecommendedAction_RESTART_BM, stored.RecommendedAction)
	require.Equal(t, 1, hem.Count())
}

// TestHealthEventsAnnotationMap_AddOrUpdateEvent_RefreshesEscalationLadder: a ladder is part of the action. A
// fault that moves from one action to a ladder with that action first, or to another ladder, replaces the stored
// event. The same ladder again does not.
func TestHealthEventsAnnotationMap_AddOrUpdateEvent_RefreshesEscalationLadder(t *testing.T) {
	fault := func(action protos.RecommendedAction, ladder ...string) *protos.HealthEvent {
		event := gpuEvent(false, "NVLINK_DOWN", &protos.Entity{EntityType: "GPU", EntityValue: "0"})
		event.RecommendedAction, event.EscalationActions = action, ladder

		return event
	}
	ladder := protos.RecommendedAction_USE_ESCALATION_LADDER
	never := func(*protos.HealthEvent) bool { return false }

	hem := NewHealthEventsAnnotationMap()
	require.True(t, hem.AddOrUpdateEvent(fault(protos.RecommendedAction_COMPONENT_RESET)))

	first := fault(ladder, "COMPONENT_RESET", "RESTART_BM")
	require.False(t, hem.Holds(first, never), "a plain action does not hold a ladder that starts with it")
	require.True(t, hem.AddOrUpdateEvent(first), "a ladder that starts with the stored action replaces it")
	require.True(t, hem.Holds(first, never))

	require.False(t, hem.AddOrUpdateEvent(fault(ladder, "COMPONENT_RESET", "RESTART_BM")), "the same ladder")

	second := fault(ladder, "COMPONENT_RESET", "RESTART_VM")
	require.False(t, hem.Holds(second, never), "an older entry with another ladder does not hold the key")
	require.True(t, hem.AddOrUpdateEvent(second), "another ladder replaces the stored one")

	stored, found := hem.GetEvent(second)
	require.True(t, found)
	require.Equal(t, []string{"COMPONENT_RESET", "RESTART_VM"}, stored.EscalationActions)
	require.Equal(t, 1, hem.Count())
}

// TestHealthEventsAnnotationMap_GetEvent tests retrieving events
func TestHealthEventsAnnotationMap_GetEvent(t *testing.T) {
	hem := NewHealthEventsAnnotationMap()

	// Add an event
	originalEvent := &protos.HealthEvent{
		Agent:          "gpu-health-monitor",
		ComponentClass: "GPU",
		CheckName:      "GpuXidError",
		NodeName:       "node1",
		IsFatal:        true,
		IsHealthy:      false,
		ErrorCode:      []string{"62"},
		EntitiesImpacted: []*protos.Entity{
			{EntityType: "GPU", EntityValue: "1"},
		},
	}
	hem.AddOrUpdateEvent(originalEvent)

	tests := []struct {
		name        string
		queryEvent  *protos.HealthEvent
		shouldFind  bool
		description string
	}{
		{
			name: "exact match should be found",
			queryEvent: &protos.HealthEvent{
				Agent:          "gpu-health-monitor",
				ComponentClass: "GPU",
				CheckName:      "GpuXidError",
				NodeName:       "node1",
				EntitiesImpacted: []*protos.Entity{
					{EntityType: "GPU", EntityValue: "1"},
				},
			},
			shouldFind:  true,
			description: "Same key fields should match",
		},
		{
			name: "healthy event should match unhealthy",
			queryEvent: &protos.HealthEvent{
				Agent:          "gpu-health-monitor",
				ComponentClass: "GPU",
				CheckName:      "GpuXidError",
				NodeName:       "node1",
				IsHealthy:      true, // Different from stored event
				EntitiesImpacted: []*protos.Entity{
					{EntityType: "GPU", EntityValue: "1"},
				},
			},
			shouldFind:  true,
			description: "IsHealthy should not affect matching",
		},
		{
			name: "different entity should not match",
			queryEvent: &protos.HealthEvent{
				Agent:          "gpu-health-monitor",
				ComponentClass: "GPU",
				CheckName:      "GpuXidError",
				NodeName:       "node1",
				EntitiesImpacted: []*protos.Entity{
					{EntityType: "GPU", EntityValue: "2"}, // Different entity
				},
			},
			shouldFind:  false,
			description: "Different entity should not match",
		},
		{
			name: "different check name should not match",
			queryEvent: &protos.HealthEvent{
				Agent:          "gpu-health-monitor",
				ComponentClass: "GPU",
				CheckName:      "NVLinkError", // Different check
				NodeName:       "node1",
				EntitiesImpacted: []*protos.Entity{
					{EntityType: "GPU", EntityValue: "1"},
				},
			},
			shouldFind:  false,
			description: "Different check name should not match",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			storedEvent, found := hem.GetEvent(tt.queryEvent)
			if found != tt.shouldFind {
				t.Errorf("GetEvent() found = %v, want %v (%s)", found, tt.shouldFind, tt.description)
			}
			if found && storedEvent == nil {
				t.Errorf("GetEvent() returned found=true but storedEvent=nil")
			}
			if !found && storedEvent != nil {
				t.Errorf("GetEvent() returned found=false but storedEvent!=nil")
			}
		})
	}
}

// TestHealthEventsAnnotationMap_RemoveEvent tests removing events
func TestHealthEventsAnnotationMap_RemoveEvent(t *testing.T) {
	tests := []struct {
		name            string
		initialEvents   []*protos.HealthEvent
		removeEvent     *protos.HealthEvent
		expectedRemoved int
		expectedCount   int
	}{
		{
			name: "recovery that names one GPU of a fault that names two keeps the fault",
			initialEvents: []*protos.HealthEvent{
				{
					Agent:          "gpu-health-monitor",
					ComponentClass: "GPU",
					CheckName:      "GpuXidError",
					NodeName:       "node1",
					EntitiesImpacted: []*protos.Entity{
						{EntityType: "GPU", EntityValue: "1"},
						{EntityType: "GPU", EntityValue: "2"},
					},
				},
			},
			removeEvent: &protos.HealthEvent{
				Agent:          "gpu-health-monitor",
				ComponentClass: "GPU",
				CheckName:      "GpuXidError",
				NodeName:       "node1",
				IsHealthy:      true, // Healthy event
				EntitiesImpacted: []*protos.Entity{
					{EntityType: "GPU", EntityValue: "1"}, // Does not name GPU 2
				},
			},
			expectedRemoved: 0,
			expectedCount:   2, // The fault stays
		},
		{
			name: "recovery that names two GPUs of a fault that names three keeps the fault",
			initialEvents: []*protos.HealthEvent{
				{
					Agent:          "gpu-health-monitor",
					ComponentClass: "GPU",
					CheckName:      "GpuXidError",
					NodeName:       "node1",
					EntitiesImpacted: []*protos.Entity{
						{EntityType: "GPU", EntityValue: "1"},
						{EntityType: "GPU", EntityValue: "2"},
						{EntityType: "GPU", EntityValue: "3"},
					},
				},
			},
			removeEvent: &protos.HealthEvent{
				Agent:          "gpu-health-monitor",
				ComponentClass: "GPU",
				CheckName:      "GpuXidError",
				NodeName:       "node1",
				IsHealthy:      true,
				EntitiesImpacted: []*protos.Entity{
					{EntityType: "GPU", EntityValue: "1"},
					{EntityType: "GPU", EntityValue: "3"}, // Does not name GPU 2
				},
			},
			expectedRemoved: 0,
			expectedCount:   3, // The fault stays
		},
		{
			name: "recovery that names every GPU of the fault clears it",
			initialEvents: []*protos.HealthEvent{
				{
					Agent:          "gpu-health-monitor",
					ComponentClass: "GPU",
					CheckName:      "GpuXidError",
					NodeName:       "node1",
					EntitiesImpacted: []*protos.Entity{
						{EntityType: "GPU", EntityValue: "1"},
						{EntityType: "GPU", EntityValue: "2"},
					},
				},
			},
			removeEvent: &protos.HealthEvent{
				Agent:          "gpu-health-monitor",
				ComponentClass: "GPU",
				CheckName:      "GpuXidError",
				NodeName:       "node1",
				IsHealthy:      true,
				EntitiesImpacted: []*protos.Entity{
					{EntityType: "GPU", EntityValue: "2"},
					{EntityType: "GPU", EntityValue: "1"},
				},
			},
			expectedRemoved: 2,
			expectedCount:   0,
		},
		{
			name: "remove non-existent entity",
			initialEvents: []*protos.HealthEvent{
				{
					Agent:          "gpu-health-monitor",
					ComponentClass: "GPU",
					CheckName:      "GpuXidError",
					NodeName:       "node1",
					EntitiesImpacted: []*protos.Entity{
						{EntityType: "GPU", EntityValue: "1"},
					},
				},
			},
			removeEvent: &protos.HealthEvent{
				Agent:          "gpu-health-monitor",
				ComponentClass: "GPU",
				CheckName:      "GpuXidError",
				NodeName:       "node1",
				IsHealthy:      true,
				EntitiesImpacted: []*protos.Entity{
					{EntityType: "GPU", EntityValue: "99"}, // Non-existent
				},
			},
			expectedRemoved: 0,
			expectedCount:   1, // Original remains
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			hem := NewHealthEventsAnnotationMap()

			// Add initial events
			for _, event := range tt.initialEvents {
				hem.AddOrUpdateEvent(event)
			}

			// Remove event
			removed := hem.RemoveEvent(tt.removeEvent)
			if removed != tt.expectedRemoved {
				t.Errorf("RemoveEvent() removed = %v, want %v", removed, tt.expectedRemoved)
			}

			if count := hem.Count(); count != tt.expectedCount {
				t.Errorf("Count() after removal = %v, want %v", count, tt.expectedCount)
			}
		})
	}
}

// TestHealthEventsAnnotationMap_GetAllCheckNames tests getting all check names
func TestHealthEventsAnnotationMap_GetAllCheckNames(t *testing.T) {
	hem := NewHealthEventsAnnotationMap()

	// Add events with different check names
	events := []*protos.HealthEvent{
		{
			Agent:          "gpu-health-monitor",
			ComponentClass: "GPU",
			CheckName:      "GpuXidError",
			NodeName:       "node1",
			EntitiesImpacted: []*protos.Entity{
				{EntityType: "GPU", EntityValue: "1"},
				{EntityType: "GPU", EntityValue: "2"},
			},
		},
		{
			Agent:          "gpu-health-monitor",
			ComponentClass: "GPU",
			CheckName:      "GpuNvLinkWatch",
			NodeName:       "node1",
			EntitiesImpacted: []*protos.Entity{
				{EntityType: "GPU", EntityValue: "1"},
			},
		},
		{
			Agent:          "gpu-health-monitor",
			ComponentClass: "GPU",
			CheckName:      "GpuThermalWatch",
			NodeName:       "node1",
			EntitiesImpacted: []*protos.Entity{
				{EntityType: "GPU", EntityValue: "3"},
			},
		},
	}

	for _, event := range events {
		hem.AddOrUpdateEvent(event)
	}

	checkNames := hem.GetAllCheckNames()
	expectedCheckNames := []string{"GpuXidError", "GpuNvLinkWatch", "GpuThermalWatch"}

	if len(checkNames) != len(expectedCheckNames) {
		t.Errorf("GetAllCheckNames() returned %d names, want %d", len(checkNames), len(expectedCheckNames))
	}

	checkNameMap := make(map[string]bool)
	for _, name := range checkNames {
		checkNameMap[name] = true
	}

	for _, expectedName := range expectedCheckNames {
		if !checkNameMap[expectedName] {
			t.Errorf("GetAllCheckNames() missing expected check name: %s", expectedName)
		}
	}
}

// TestHealthEventsAnnotationMap_CheckLevelHealthyEvent tests check-level healthy events (no entities)
func TestHealthEventsAnnotationMap_CheckLevelHealthyEvent(t *testing.T) {
	tests := []struct {
		name            string
		initialEvents   []*protos.HealthEvent
		healthyEvent    *protos.HealthEvent
		shouldMatch     bool
		expectedRemoved int
		expectedCount   int
	}{
		{
			name: "check-level healthy event should match and remove all entities for that check",
			initialEvents: []*protos.HealthEvent{
				{
					Agent:          "syslog-health-monitor",
					ComponentClass: "GPU",
					CheckName:      "SysLogsXIDError",
					NodeName:       "node1",
					Version:        1,
					IsFatal:        true,
					IsHealthy:      false,
					ErrorCode:      []string{"79"},
					EntitiesImpacted: []*protos.Entity{
						{EntityType: "PCI", EntityValue: "0000:b4:00"},
						{EntityType: "GPUID", EntityValue: "GPU-0b32a29e-0c94-cd1a-d44a-4e3ea8b2e3fc"},
					},
				},
			},
			healthyEvent: &protos.HealthEvent{
				Agent:            "syslog-health-monitor",
				ComponentClass:   "GPU",
				CheckName:        "SysLogsXIDError",
				NodeName:         "node1",
				Version:          1,
				IsHealthy:        true,
				Message:          "No Health Failures",
				EntitiesImpacted: []*protos.Entity{}, // Empty - means all entities healthy
			},
			shouldMatch:     true,
			expectedRemoved: 2, // Should remove both PCI and GPUID entities
			expectedCount:   0, // Map should be empty after removal
		},
		{
			name: "check-level healthy event should only remove matching check",
			initialEvents: []*protos.HealthEvent{
				{
					Agent:          "syslog-health-monitor",
					ComponentClass: "GPU",
					CheckName:      "SysLogsXIDError",
					NodeName:       "node1",
					Version:        1,
					IsHealthy:      false,
					EntitiesImpacted: []*protos.Entity{
						{EntityType: "PCI", EntityValue: "0000:b4:00"},
					},
				},
				{
					Agent:          "syslog-health-monitor",
					ComponentClass: "GPU",
					CheckName:      "SysLogsSXIDError", // Different check
					NodeName:       "node1",
					Version:        1,
					IsHealthy:      false,
					EntitiesImpacted: []*protos.Entity{
						{EntityType: "PCI", EntityValue: "0000:b4:00"},
					},
				},
			},
			healthyEvent: &protos.HealthEvent{
				Agent:            "syslog-health-monitor",
				ComponentClass:   "GPU",
				CheckName:        "SysLogsXIDError", // Only matches first check
				NodeName:         "node1",
				Version:          1,
				IsHealthy:        true,
				EntitiesImpacted: []*protos.Entity{}, // Empty
			},
			shouldMatch:     true,
			expectedRemoved: 1, // Only removes SysLogsXIDError
			expectedCount:   1, // SysLogsSXIDError remains
		},
		{
			name: "check-level healthy event with no matching check should not remove anything",
			initialEvents: []*protos.HealthEvent{
				{
					Agent:          "gpu-health-monitor",
					ComponentClass: "GPU",
					CheckName:      "GpuXidError",
					NodeName:       "node1",
					Version:        1,
					IsHealthy:      false,
					EntitiesImpacted: []*protos.Entity{
						{EntityType: "GPU", EntityValue: "0"},
					},
				},
			},
			healthyEvent: &protos.HealthEvent{
				Agent:            "syslog-health-monitor", // Same agent
				ComponentClass:   "GPU",
				CheckName:        "SysLogsSXIDError", // Different check name
				NodeName:         "node1",
				Version:          1,
				IsHealthy:        true,
				EntitiesImpacted: []*protos.Entity{}, // Empty
			},
			shouldMatch:     false,
			expectedRemoved: 0,
			expectedCount:   1, // Original remains
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			hem := NewHealthEventsAnnotationMap()

			// Add initial events
			for _, event := range tt.initialEvents {
				hem.AddOrUpdateEvent(event)
			}

			// Check if GetEvent finds the check
			_, found := hem.GetEvent(tt.healthyEvent)
			if found != tt.shouldMatch {
				t.Errorf("GetEvent() found = %v, want %v", found, tt.shouldMatch)
			}

			// Remove using healthy event
			removed := hem.RemoveEvent(tt.healthyEvent)
			if removed != tt.expectedRemoved {
				t.Errorf("RemoveEvent() removed = %v, want %v", removed, tt.expectedRemoved)
			}

			if count := hem.Count(); count != tt.expectedCount {
				t.Errorf("Count() after removal = %v, want %v", count, tt.expectedCount)
			}
		})
	}
}

// TestHealthEventsAnnotationMap_JSONSerialization tests JSON marshaling and unmarshaling
func TestHealthEventsAnnotationMap_JSONSerialization(t *testing.T) {
	// Create original map with events
	originalMap := NewHealthEventsAnnotationMap()

	event1 := &protos.HealthEvent{
		Version:        1,
		Agent:          "gpu-health-monitor",
		ComponentClass: "GPU",
		CheckName:      "GpuXidError",
		NodeName:       "node1",
		IsFatal:        true,
		IsHealthy:      false,
		Message:        "XID error occurred",
		EntitiesImpacted: []*protos.Entity{
			{EntityType: "GPU", EntityValue: "1"},
		},
	}

	event2 := &protos.HealthEvent{
		Version:        1,
		Agent:          "gpu-health-monitor",
		ComponentClass: "GPU",
		CheckName:      "GpuNvLinkWatch",
		NodeName:       "node1",
		IsFatal:        true,
		IsHealthy:      false,
		Message:        "NVLink 0 is down",
		EntitiesImpacted: []*protos.Entity{
			{EntityType: "GPU", EntityValue: "1"},
		},
	}

	originalMap.AddOrUpdateEvent(event1)
	originalMap.AddOrUpdateEvent(event2)

	// Test marshaling
	jsonData, err := json.Marshal(originalMap)
	if err != nil {
		t.Fatalf("Failed to marshal HealthEventsAnnotationMap: %v", err)
	}

	// Verify JSON structure - should be an array of events
	var jsonArray []map[string]any
	if err := json.Unmarshal(jsonData, &jsonArray); err != nil {
		t.Fatalf("Marshaled JSON is not an array: %v", err)
	}

	if len(jsonArray) != 2 {
		t.Errorf("Expected 2 events in JSON array, got %d", len(jsonArray))
	}

	// Test unmarshaling
	newMap := NewHealthEventsAnnotationMap()
	if err := json.Unmarshal(jsonData, newMap); err != nil {
		t.Fatalf("Failed to unmarshal HealthEventsAnnotationMap: %v", err)
	}

	// Verify count matches
	if newMap.Count() != originalMap.Count() {
		t.Errorf("Unmarshaled map count = %v, want %v", newMap.Count(), originalMap.Count())
	}

	// Verify events can be retrieved
	if _, found := newMap.GetEvent(event1); !found {
		t.Errorf("Event1 not found in unmarshaled map")
	}
	if _, found := newMap.GetEvent(event2); !found {
		t.Errorf("Event2 not found in unmarshaled map")
	}

	// Test that entity-level keys are recreated correctly
	healthyEvent := &protos.HealthEvent{
		Version:        1,
		Agent:          "gpu-health-monitor",
		ComponentClass: "GPU",
		CheckName:      "GpuXidError",
		NodeName:       "node1",
		IsHealthy:      true,
		EntitiesImpacted: []*protos.Entity{
			{EntityType: "GPU", EntityValue: "1"},
		},
	}

	if _, found := newMap.GetEvent(healthyEvent); !found {
		t.Errorf("Healthy event should match stored unhealthy event after unmarshaling")
	}
}

// TestHealthEventsAnnotationMap_MarshalJSONDeduplication tests that MarshalJSON deduplicates events
// when multiple entities reference the same event object
func TestHealthEventsAnnotationMap_MarshalJSONDeduplication(t *testing.T) {
	hem := NewHealthEventsAnnotationMap()

	// Add an event with multiple entities (mimics syslog-health-monitor behavior)
	event := &protos.HealthEvent{
		Version:        1,
		Agent:          "syslog-health-monitor",
		ComponentClass: "GPU",
		CheckName:      "SysLogsXIDError",
		NodeName:       "node1",
		IsFatal:        true,
		IsHealthy:      false,
		Message:        "ROBUST_CHANNEL_GPU_HAS_FALLEN_OFF_THE_BUS",
		ErrorCode:      []string{"79"},
		EntitiesImpacted: []*protos.Entity{
			{EntityType: "PCI", EntityValue: "0000:b4:00"},
			{EntityType: "GPUID", EntityValue: "GPU-0b32a29e-0c94-cd1a-d44a-4e3ea8b2e3fc"},
		},
	}

	hem.AddOrUpdateEvent(event)

	// Marshal to JSON
	jsonData, err := json.Marshal(hem)
	if err != nil {
		t.Fatalf("Failed to marshal: %v", err)
	}

	// Unmarshal to check structure
	var eventsArray []*protos.HealthEvent
	if err := json.Unmarshal(jsonData, &eventsArray); err != nil {
		t.Fatalf("Failed to unmarshal: %v", err)
	}

	// Should have only 1 event in the array, not 2 duplicates
	if len(eventsArray) != 1 {
		t.Errorf("Expected 1 unique event in JSON array, got %d (duplication bug if >1)", len(eventsArray))
	}

	// Verify the event is correct
	if len(eventsArray) == 1 {
		if eventsArray[0].CheckName != "SysLogsXIDError" {
			t.Errorf("Expected CheckName SysLogsXIDError, got %s", eventsArray[0].CheckName)
		}
		if len(eventsArray[0].EntitiesImpacted) != 2 {
			t.Errorf("Expected 2 entities in event, got %d", len(eventsArray[0].EntitiesImpacted))
		}
	}
}

// ---------------------------------------------------------------------------
// ErrorCode-aware matching tests
// ---------------------------------------------------------------------------

func unhealthyXIDEventOnGPU(checkName string, errorCode string, gpu string) *protos.HealthEvent {
	return &protos.HealthEvent{
		Version:        1,
		Agent:          "syslog-health-monitor",
		ComponentClass: "GPU",
		CheckName:      checkName,
		NodeName:       "node1",
		IsFatal:        true,
		IsHealthy:      false,
		ErrorCode:      []string{errorCode},
		EntitiesImpacted: []*protos.Entity{
			{EntityType: "GPU", EntityValue: gpu},
		},
	}
}

// TestRemoveEvent_EntityOnlyHealthyEventClearsAllErrorCodes verifies that an
// entity-only healthy event (no ErrorCode), as emitted by real recovery
// observations like a successful GPU reset, still clears every prior fault
// code on the matching entity.
func TestRemoveEvent_EntityOnlyHealthyEventClearsAllErrorCodes(t *testing.T) {
	hem := NewHealthEventsAnnotationMap()
	hem.AddOrUpdateEvent(unhealthyXIDEventOnGPU("SysLogsXIDError", "163", "GPU-1"))
	hem.AddOrUpdateEvent(unhealthyXIDEventOnGPU("SysLogsXIDError", "98", "GPU-1"))

	if got := hem.Count(); got != 2 {
		t.Fatalf("setup: expected 2 stored keys, got %d", got)
	}

	healthy := &protos.HealthEvent{
		Version:        1,
		Agent:          "syslog-health-monitor",
		ComponentClass: "GPU",
		CheckName:      "SysLogsXIDError",
		NodeName:       "node1",
		IsHealthy:      true,
		EntitiesImpacted: []*protos.Entity{
			{EntityType: "GPU", EntityValue: "GPU-1"},
		},
		// no ErrorCode → real component-recovery event
	}

	removed := hem.RemoveEvent(healthy)
	if removed != 2 {
		t.Errorf("removed = %d, want 2 (entity-only healthy event must clear every code)", removed)
	}

	if !hem.IsEmpty() {
		t.Errorf("map should be empty after entity-only recovery, count=%d", hem.Count())
	}
}

// TestRemoveEvent_ScopedHealthyEventClearsOnlyMatchingErrorCode covers the
// synthetic cancellation event path: a healthy event scoped to a specific
// ErrorCode must clear only the matching prior fault.
func TestRemoveEvent_ScopedHealthyEventClearsOnlyMatchingErrorCode(t *testing.T) {
	hem := NewHealthEventsAnnotationMap()
	hem.AddOrUpdateEvent(unhealthyXIDEventOnGPU("SysLogsXIDError", "163", "GPU-1"))
	hem.AddOrUpdateEvent(unhealthyXIDEventOnGPU("SysLogsXIDError", "98", "GPU-1"))

	cancellation := &protos.HealthEvent{
		Version:        1,
		Agent:          "syslog-health-monitor",
		ComponentClass: "GPU",
		CheckName:      "SysLogsXIDError",
		NodeName:       "node1",
		IsHealthy:      true,
		ErrorCode:      []string{"163"},
		EntitiesImpacted: []*protos.Entity{
			{EntityType: "GPU", EntityValue: "GPU-1"},
		},
	}

	removed := hem.RemoveEvent(cancellation)
	if removed != 1 {
		t.Errorf("removed = %d, want 1 (only XID 163 should be cleared)", removed)
	}

	if hem.Count() != 1 {
		t.Errorf("Count() = %d, want 1 (XID 98 must remain active)", hem.Count())
	}

	// XID 98 is still findable.
	stillStored := unhealthyXIDEventOnGPU("SysLogsXIDError", "98", "GPU-1")
	if _, found := hem.GetEvent(stillStored); !found {
		t.Errorf("XID 98 entry was incorrectly cleared by a XID-163-scoped cancellation")
	}
}

// TestRemoveEvent_ScopedHealthyEventWithNonMatchingErrorCodeClearsNothing
// guards against a misconfigured rule clearing an unrelated active fault.
func TestRemoveEvent_ScopedHealthyEventWithNonMatchingErrorCodeClearsNothing(t *testing.T) {
	hem := NewHealthEventsAnnotationMap()
	hem.AddOrUpdateEvent(unhealthyXIDEventOnGPU("SysLogsXIDError", "163", "GPU-1"))

	cancellation := &protos.HealthEvent{
		Version:        1,
		Agent:          "syslog-health-monitor",
		ComponentClass: "GPU",
		CheckName:      "SysLogsXIDError",
		NodeName:       "node1",
		IsHealthy:      true,
		ErrorCode:      []string{"999"},
		EntitiesImpacted: []*protos.Entity{
			{EntityType: "GPU", EntityValue: "GPU-1"},
		},
	}

	removed := hem.RemoveEvent(cancellation)
	if removed != 0 {
		t.Errorf("removed = %d, want 0 (non-matching ErrorCode must not clear)", removed)
	}

	if hem.Count() != 1 {
		t.Errorf("Count() = %d, want 1 (the original fault must remain)", hem.Count())
	}
}

// Distinct error codes on the same entity stored under distinct keys means an
// incoming healthy event with empty ErrorCode still finds them via the
// asymmetric matching rule, and only one of them when scoped.
func TestGetEvent_AsymmetricErrorCodeMatching(t *testing.T) {
	hem := NewHealthEventsAnnotationMap()
	hem.AddOrUpdateEvent(unhealthyXIDEventOnGPU("SysLogsXIDError", "163", "GPU-1"))
	hem.AddOrUpdateEvent(unhealthyXIDEventOnGPU("SysLogsXIDError", "98", "GPU-1"))

	// Empty ErrorCode → matches any stored key for the entity.
	any := &protos.HealthEvent{
		Version:        1,
		Agent:          "syslog-health-monitor",
		ComponentClass: "GPU",
		CheckName:      "SysLogsXIDError",
		NodeName:       "node1",
		IsHealthy:      true,
		EntitiesImpacted: []*protos.Entity{
			{EntityType: "GPU", EntityValue: "GPU-1"},
		},
	}
	if _, found := hem.GetEvent(any); !found {
		t.Errorf("empty-ErrorCode healthy event must match a stored key for the entity")
	}

	// Scoped to "98" → matches only that one.
	scoped := &protos.HealthEvent{
		Version:        1,
		Agent:          "syslog-health-monitor",
		ComponentClass: "GPU",
		CheckName:      "SysLogsXIDError",
		NodeName:       "node1",
		IsHealthy:      true,
		ErrorCode:      []string{"98"},
		EntitiesImpacted: []*protos.Entity{
			{EntityType: "GPU", EntityValue: "GPU-1"},
		},
	}
	got, found := hem.GetEvent(scoped)
	if !found {
		t.Fatalf("scoped healthy event must match the stored key with ErrorCode 98")
	}

	if got.ErrorCode[0] != "98" {
		t.Errorf("matched event ErrorCode = %v, want [98]", got.ErrorCode)
	}
}

func TestAddOrUpdateEventFiltered_PartialCompoundProjectionSurvivesJSONRoundTrip(t *testing.T) {
	event := &protos.HealthEvent{
		Version: 1, Agent: "agent", ComponentClass: "GPU", CheckName: "check", NodeName: "node-a",
		ErrorCode: []string{"48", "79"},
		EntitiesImpacted: []*protos.Entity{
			{EntityType: "GPU", EntityValue: "A"},
			{EntityType: "GPU", EntityValue: "B"},
		},
	}
	annotation := NewHealthEventsAnnotationMap()
	require.True(t, annotation.AddOrUpdateEventFiltered(event, func(key HealthEventKey) bool {
		return !(key.EntityValue == "A" && key.ErrorCode == "79")
	}))
	require.Equal(t, 3, annotation.Count())

	encoded, err := json.Marshal(annotation)
	require.NoError(t, err)
	roundTripped := NewHealthEventsAnnotationMap()
	require.NoError(t, json.Unmarshal(encoded, roundTripped))
	require.Equal(t, 3, roundTripped.Count())
	_, exists := roundTripped.Events[HealthEventKey{
		Agent: "agent", ComponentClass: "GPU", CheckName: "check", NodeName: "node-a",
		Version: 1, EntityType: "GPU", EntityValue: "A", ErrorCode: "79",
	}]
	require.False(t, exists, "serialization must not recreate a filtered-out effect")
}

func TestAddOrUpdateEventFiltered_PartialEscalationSurvivesJSONRoundTrip(t *testing.T) {
	compound := &protos.HealthEvent{
		Version: 1, Agent: "agent", ComponentClass: "GPU", CheckName: "check", NodeName: "node-a",
		ErrorCode:         []string{"79"},
		RecommendedAction: protos.RecommendedAction_COMPONENT_RESET,
		EntitiesImpacted: []*protos.Entity{
			{EntityType: "GPU", EntityValue: "A"},
			{EntityType: "GPU", EntityValue: "B"},
		},
	}
	escalated := proto.Clone(compound).(*protos.HealthEvent)
	escalated.RecommendedAction = protos.RecommendedAction_CONTACT_SUPPORT

	annotation := NewHealthEventsAnnotationMap()
	require.True(t, annotation.AddOrUpdateEvent(compound))
	require.True(t, annotation.AddOrUpdateEventFiltered(escalated, func(key HealthEventKey) bool {
		return key.EntityValue == "A"
	}))

	for range 20 {
		encoded, err := json.Marshal(annotation)
		require.NoError(t, err)
		roundTripped := NewHealthEventsAnnotationMap()
		require.NoError(t, json.Unmarshal(encoded, roundTripped))

		for key, event := range roundTripped.Events {
			switch key.EntityValue {
			case "A":
				assert.Equal(t, protos.RecommendedAction_CONTACT_SUPPORT, event.GetRecommendedAction())
			case "B":
				assert.Equal(t, protos.RecommendedAction_COMPONENT_RESET, event.GetRecommendedAction())
			default:
				t.Fatalf("unexpected entity %q", key.EntityValue)
			}
		}
		annotation = roundTripped
	}
}

func TestAddOrUpdateEvent_PartialEscalationSurvivesJSONRoundTrip(t *testing.T) {
	compound := &protos.HealthEvent{
		Version: 1, Agent: "agent", ComponentClass: "GPU", CheckName: "check", NodeName: "node-a",
		ErrorCode:         []string{"79"},
		RecommendedAction: protos.RecommendedAction_COMPONENT_RESET,
		EntitiesImpacted: []*protos.Entity{
			{EntityType: "GPU", EntityValue: "A"},
			{EntityType: "GPU", EntityValue: "B"},
		},
	}
	// The escalation arrives as its own event for GPU A only, through the unfiltered path.
	escalated := proto.Clone(compound).(*protos.HealthEvent)
	escalated.RecommendedAction = protos.RecommendedAction_CONTACT_SUPPORT
	escalated.EntitiesImpacted = []*protos.Entity{{EntityType: "GPU", EntityValue: "A"}}

	annotation := NewHealthEventsAnnotationMap()
	require.True(t, annotation.AddOrUpdateEvent(compound))
	require.True(t, annotation.AddOrUpdateEvent(escalated))

	for range 20 {
		encoded, err := json.Marshal(annotation)
		require.NoError(t, err)
		roundTripped := NewHealthEventsAnnotationMap()
		require.NoError(t, json.Unmarshal(encoded, roundTripped))

		require.Equal(t, 2, roundTripped.Count())
		for key, event := range roundTripped.Events {
			switch key.EntityValue {
			case "A":
				assert.Equal(t, protos.RecommendedAction_CONTACT_SUPPORT, event.GetRecommendedAction())
			case "B":
				assert.Equal(t, protos.RecommendedAction_COMPONENT_RESET, event.GetRecommendedAction())
			default:
				t.Fatalf("unexpected entity %q", key.EntityValue)
			}
		}
		annotation = roundTripped
	}
}

func TestAddOrUpdateEventFiltered_CompoundEventsRemainCompact(t *testing.T) {
	annotation := NewHealthEventsAnnotationMap()
	for eventIndex := range 10 {
		compound := &protos.HealthEvent{
			Version: 1, Agent: "agent", ComponentClass: "GPU",
			CheckName: fmt.Sprintf("check-%d", eventIndex), NodeName: "node-a",
			ErrorCode: []string{"48", "79", "94", "95"},
			Message:   strings.Repeat("diagnostic detail ", 256),
		}
		for entityIndex := range 8 {
			compound.EntitiesImpacted = append(compound.EntitiesImpacted, &protos.Entity{
				EntityType: "GPU", EntityValue: fmt.Sprintf("GPU-%d", entityIndex),
			})
		}
		require.True(t, annotation.AddOrUpdateEvent(compound))

		escalated := proto.Clone(compound).(*protos.HealthEvent)
		escalated.RecommendedAction = protos.RecommendedAction_CONTACT_SUPPORT
		require.True(t, annotation.AddOrUpdateEventFiltered(escalated, func(key HealthEventKey) bool {
			return key.EntityValue == "GPU-0"
		}))
	}

	encoded, err := json.Marshal(annotation)
	require.NoError(t, err)
	assert.Less(t, len(encoded), 256*1024,
		"exact projections must stay within Kubernetes' total annotation budget")

	roundTripped := NewHealthEventsAnnotationMap()
	require.NoError(t, json.Unmarshal(encoded, roundTripped))
	assert.Equal(t, 10*8*4, roundTripped.Count())
	for key, event := range roundTripped.Events {
		if key.EntityValue == "GPU-0" {
			assert.Equal(t, protos.RecommendedAction_CONTACT_SUPPORT, event.GetRecommendedAction())
		} else {
			assert.Equal(t, protos.RecommendedAction_NONE, event.GetRecommendedAction())
		}
	}
}

// A full NodeHealth object can contain 256 faults on 128 devices. Each fault here has eight entity keys.
// A partial clear on one device must not duplicate the entities of every other fault in metadata.
func TestAddOrUpdateEvent_FullCompoundFaults_FitNodeAnnotation(t *testing.T) {
	held := NewHealthEventsAnnotationMap()

	for device := range 128 {
		var entities []*protos.Entity
		for index := range 8 {
			entities = append(entities, &protos.Entity{
				EntityType: fmt.Sprintf("DEV%d", index), EntityValue: fmt.Sprintf("%03d", device),
			})
		}

		for index, code := range []string{"48", "79"} {
			event := gpuEvent(false, code, entities...)
			event.Id = fmt.Sprintf("00000000-0000-4000-8000-000000000000-%d", 2*device+index+1)
			event.RecommendedAction = protos.RecommendedAction_CONTACT_SUPPORT
			require.True(t, held.AddOrUpdateEvent(event))
		}
	}

	roundTrip := func(count int) {
		t.Helper()

		data, err := json.Marshal(held)
		require.NoError(t, err)
		require.NoError(t, validation.ValidateAnnotationsSize(map[string]string{"quarantineHealthEvent": string(data)}))
		require.NoError(t, json.Unmarshal(data, held))
		require.Equal(t, count, held.Count())
	}

	roundTrip(256 * 8)

	// A recovery clears a fault when it names every entity of it (ADR-085), so it clears the code 48 fault of
	// device 000, and its code 79 fault stays.
	var entities []*protos.Entity
	for index := range 8 {
		entities = append(entities, &protos.Entity{EntityType: fmt.Sprintf("DEV%d", index), EntityValue: "000"})
	}

	require.Equal(t, 8, held.RemoveEvent(gpuEvent(true, "48", entities...)))
	roundTrip(256*8 - 8)
}

func TestRemoveEventFiltered_CheckWideRecoveryPreservesShadowedEntity(t *testing.T) {
	annotation := NewHealthEventsAnnotationMap()
	for _, entity := range []string{"A", "B"} {
		require.True(t, annotation.AddOrUpdateEvent(&protos.HealthEvent{
			Version: 1, Agent: "agent", ComponentClass: "GPU", CheckName: "check", NodeName: "node-a",
			EntitiesImpacted: []*protos.Entity{{EntityType: "GPU", EntityValue: entity}},
		}))
	}
	recovery := &protos.HealthEvent{
		Version: 1, Agent: "agent", ComponentClass: "GPU", CheckName: "check", NodeName: "node-a",
		IsHealthy: true,
	}

	removed := annotation.RemoveEventFiltered(recovery, func(key HealthEventKey) bool {
		return key.EntityValue != "A"
	})
	require.Equal(t, 1, removed)
	require.Equal(t, 1, annotation.Count())
	for key := range annotation.Events {
		require.Equal(t, "A", key.EntityValue)
	}
}

func TestRemoveEvent_PartialCompoundRemovalSurvivesJSONRoundTrip(t *testing.T) {
	annotation := NewHealthEventsAnnotationMap()
	compound := &protos.HealthEvent{
		Version: 1, Agent: "agent", ComponentClass: "GPU", CheckName: "check", NodeName: "node-a",
		ErrorCode: []string{"79"},
		EntitiesImpacted: []*protos.Entity{
			{EntityType: "GPU", EntityValue: "A"},
			{EntityType: "GPU", EntityValue: "B"},
		},
	}
	require.True(t, annotation.AddOrUpdateEvent(compound))
	// Cold-start replay can remove part of a fault: its filter keeps the keys that a newer event holds.
	require.Equal(t, 1, annotation.RemoveEventFiltered(&protos.HealthEvent{
		Version: 1, Agent: "agent", ComponentClass: "GPU", CheckName: "check", NodeName: "node-a",
		IsHealthy: true, ErrorCode: []string{"79"},
		EntitiesImpacted: []*protos.Entity{
			{EntityType: "GPU", EntityValue: "A"},
			{EntityType: "GPU", EntityValue: "B"},
		},
	}, func(key HealthEventKey) bool { return key.EntityValue == "A" }))

	encoded, err := json.Marshal(annotation)
	require.NoError(t, err)
	roundTripped := NewHealthEventsAnnotationMap()
	require.NoError(t, json.Unmarshal(encoded, roundTripped))
	require.Equal(t, 1, roundTripped.Count())
	for key := range roundTripped.Events {
		require.Equal(t, "B", key.EntityValue)
		require.Equal(t, "79", key.ErrorCode)
	}
}

// gpuEvent builds a GpuNvlinkWatch event on node1.
func gpuEvent(healthy bool, errorCode string, entities ...*protos.Entity) *protos.HealthEvent {
	e := &protos.HealthEvent{
		Version:          1,
		Agent:            "gpu-health-monitor",
		ComponentClass:   "GPU",
		CheckName:        "GpuNvlinkWatch",
		NodeName:         "node1",
		IsFatal:          !healthy,
		IsHealthy:        healthy,
		EntitiesImpacted: entities,
	}
	if errorCode != "" {
		e.ErrorCode = []string{errorCode}
	}

	return e
}

// gpuSlot returns the GPU, PCI and GPU_UUID entities of one GPU.
func gpuSlot(idx, pci, uuid string) []*protos.Entity {
	return []*protos.Entity{
		{EntityType: "GPU", EntityValue: idx},
		{EntityType: "PCI", EntityValue: pci},
		{EntityType: "GPU_UUID", EntityValue: uuid},
	}
}

// TestRemoveEvent_ReplacedGPU: a healthy event clears the fault of a replaced
// GPU only when it names the replaced GPU's own entities.
func TestRemoveEvent_ReplacedGPU(t *testing.T) {
	uuidOnly := &protos.Entity{EntityType: "GPU_UUID", EntityValue: "GPU-new0"}

	tests := []struct {
		name          string
		healthy       *protos.HealthEvent
		wantRemaining int
	}{
		{
			name:          "stored entities of the old GPU clear all keys",
			healthy:       gpuEvent(true, "NVLINK_DOWN", gpuSlot("0", "0000:04:00", "GPU-old0")...),
			wantRemaining: 0,
		},
		{
			name:          "new UUID in the same slot clears nothing",
			healthy:       gpuEvent(true, "NVLINK_DOWN", gpuSlot("0", "0000:04:00", "GPU-new0")...),
			wantRemaining: 3,
		},
		{
			name:          "different error code clears nothing",
			healthy:       gpuEvent(true, "FIELD_VIOLATION", gpuSlot("0", "0000:04:00", "GPU-old0")...),
			wantRemaining: 3,
		},
		{
			name:          "UUID-only event of another GPU clears nothing",
			healthy:       gpuEvent(true, "NVLINK_DOWN", uuidOnly),
			wantRemaining: 3,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			hem := NewHealthEventsAnnotationMap()
			hem.AddOrUpdateEvent(gpuEvent(false, "NVLINK_DOWN", gpuSlot("0", "0000:04:00", "GPU-old0")...))

			hem.RemoveEvent(tt.healthy)

			assert.Equal(t, tt.wantRemaining, hem.Count())
		})
	}
}

// TestGetEvent_UnhealthyReplacedGPUDoesNotMatchOldUUID: an unhealthy event on a replaced GPU is a new fault.
func TestGetEvent_UnhealthyReplacedGPUDoesNotMatchOldUUID(t *testing.T) {
	hem := NewHealthEventsAnnotationMap()
	hem.AddOrUpdateEvent(gpuEvent(false, "NVLINK_DOWN", gpuSlot("0", "0000:04:00", "GPU-old0")...))

	unhealthy := gpuEvent(false, "NVLINK_DOWN", &protos.Entity{EntityType: "GPU_UUID", EntityValue: "GPU-new0"})
	_, found := hem.GetEvent(unhealthy)

	assert.False(t, found)
}

func TestSameFaultEntities(t *testing.T) {
	gpu := func(value string) *protos.Entity { return &protos.Entity{EntityType: "GPU", EntityValue: value} }
	tests := []struct {
		name string
		a, b []*protos.Entity
		want bool
	}{
		{name: "same entities in another order", a: []*protos.Entity{gpu("0"), gpu("1")}, b: []*protos.Entity{gpu("1"), gpu("0")}, want: true},
		{name: "different entities", a: []*protos.Entity{gpu("0")}, b: []*protos.Entity{gpu("1")}, want: false},
		{name: "repeated entity", a: []*protos.Entity{gpu("0"), gpu("0")}, b: []*protos.Entity{gpu("0"), gpu("1")}, want: false},
		{name: "subset", a: []*protos.Entity{gpu("0")}, b: []*protos.Entity{gpu("0"), gpu("1")}, want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, sameFaultEntities(gpuEvent(false, "", tt.a...), gpuEvent(false, "", tt.b...)))
			assert.Equal(t, tt.want, sameFaultEntities(gpuEvent(false, "", tt.b...), gpuEvent(false, "", tt.a...)))
		})
	}
}

// TestAddOrUpdateEvent_SharedKeysMoveToTheNewFault: GPUs 1 and 2 move to indices 0 and 1 and stay
// faulty with the same action. Their current faults reuse keys of the old faults (index 1, and each
// GPU's PCI address and UUID). The keys must move to the current faults, so the recoveries for the
// old entities do not remove them.
func TestAddOrUpdateEvent_SharedKeysMoveToTheNewFault(t *testing.T) {
	hem := NewHealthEventsAnnotationMap()

	for _, entities := range [][]*protos.Entity{
		gpuSlot("1", "0000:05:00", "GPU-1"),
		gpuSlot("2", "0000:06:00", "GPU-2"),
		gpuSlot("0", "0000:05:00", "GPU-1"),
		gpuSlot("1", "0000:06:00", "GPU-2"),
	} {
		fault := gpuEvent(false, "NVLINK_DOWN", entities...)
		fault.RecommendedAction = protos.RecommendedAction_COMPONENT_RESET
		hem.AddOrUpdateEvent(fault)
	}

	hem.RemoveEvent(gpuEvent(true, "", gpuSlot("1", "0000:05:00", "GPU-1")...))
	hem.RemoveEvent(gpuEvent(true, "", gpuSlot("2", "0000:06:00", "GPU-2")...))

	for _, entity := range append(gpuSlot("0", "0000:05:00", "GPU-1"), gpuSlot("1", "0000:06:00", "GPU-2")...) {
		_, found := hem.GetEvent(gpuEvent(false, "", entity))
		assert.True(t, found, "key %s:%s of a current fault was removed", entity.EntityType, entity.EntityValue)
	}

	hem.RemoveEvent(gpuEvent(true, "", gpuSlot("0", "0000:05:00", "GPU-1")...))
	require.False(t, hem.IsEmpty(), "GPU 2 is still faulty, node must stay quarantined")

	hem.RemoveEvent(gpuEvent(true, "", gpuSlot("1", "0000:06:00", "GPU-2")...))
	assert.True(t, hem.IsEmpty(), "stale keys left: %d", hem.Count())
}

// TestRemoveEvent_ReplacedGPU_ClearsOnlyTheOldGPU: GPU A is replaced by GPU B in the same slot and B
// is faulty. The healthy event for A's stored entities clears A's fault and keeps B's, on the check
// where A had a fault and on a check where only B has one.
func TestRemoveEvent_ReplacedGPU_ClearsOnlyTheOldGPU(t *testing.T) {
	otherCheck := func(e *protos.HealthEvent) *protos.HealthEvent {
		e.CheckName = "GpuXidError"

		return e
	}

	tests := []struct {
		name   string
		action protos.RecommendedAction
	}{
		{name: "same recommended action", action: protos.RecommendedAction_COMPONENT_RESET},
		{name: "escalated recommended action", action: protos.RecommendedAction_RESTART_VM},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			hem := NewHealthEventsAnnotationMap()

			faultA := gpuEvent(false, "NVLINK_DOWN", gpuSlot("0", "0000:04:00", "GPU-A")...)
			faultA.RecommendedAction = protos.RecommendedAction_COMPONENT_RESET
			hem.AddOrUpdateEvent(faultA)

			faultB := gpuEvent(false, "NVLINK_DOWN", gpuSlot("0", "0000:04:00", "GPU-B")...)
			faultB.RecommendedAction = tt.action
			hem.AddOrUpdateEvent(faultB)

			faultBOtherCheck := otherCheck(gpuEvent(false, "XID_79", gpuSlot("0", "0000:04:00", "GPU-B")...))
			hem.AddOrUpdateEvent(faultBOtherCheck)

			hem.RemoveEvent(gpuEvent(true, "", gpuSlot("0", "0000:04:00", "GPU-A")...))
			hem.RemoveEvent(otherCheck(gpuEvent(true, "", gpuSlot("0", "0000:04:00", "GPU-A")...)))

			require.False(t, hem.IsEmpty(), "GPU B is faulty, node must stay quarantined")

			uuid := func(v string) *protos.Entity { return &protos.Entity{EntityType: "GPU_UUID", EntityValue: v} }

			_, found := hem.GetEvent(gpuEvent(false, "", uuid("GPU-A")))
			assert.False(t, found, "GPU A's fault must clear")

			_, found = hem.GetEvent(gpuEvent(false, "", uuid("GPU-B")))
			assert.True(t, found, "GPU B's fault on the same check must stay")

			_, found = hem.GetEvent(otherCheck(gpuEvent(false, "", uuid("GPU-B"))))
			assert.True(t, found, "GPU B's fault on the other check must stay")

			for _, key := range []string{"GPU", "PCI"} {
				value := map[string]string{"GPU": "0", "PCI": "0000:04:00"}[key]
				_, found = hem.GetEvent(otherCheck(gpuEvent(false, "",
					&protos.Entity{EntityType: key, EntityValue: value})))
				assert.True(t, found, "GPU B's %s key on the other check must stay", key)
			}

			hem.RemoveEvent(gpuEvent(true, "", gpuSlot("0", "0000:04:00", "GPU-B")...))
			hem.RemoveEvent(otherCheck(gpuEvent(true, "", gpuSlot("0", "0000:04:00", "GPU-B")...)))
			assert.True(t, hem.IsEmpty(), "stale keys left: %d", hem.Count())
		})
	}
}

// TestRemoveEvent_AnnotationFromOlderVersion_StillMatches: an annotation written by an older
// fault-quarantine, without the recorded entities or with the GPU slot metadata it used to write,
// still loads, and its faults clear only through their own entities.
func TestRemoveEvent_AnnotationFromOlderVersion_StillMatches(t *testing.T) {
	slotMetadata := map[string]string{
		"nvsentinel.dgxc.nvidia.com/gpu-recovery-slot": `[{"entityType":"GPU","entityValue":"0"},` +
			`{"entityType":"PCI","entityValue":"0000:04:00"}]`,
	}

	tests := []struct {
		name     string
		entities []*protos.Entity
		metadata map[string]string
	}{
		{name: "no metadata", entities: gpuSlot("0", "0000:04:00", "GPU-0")},
		{name: "GPU slot metadata", entities: gpuSlot("0", "0000:04:00", "GPU-0"), metadata: slotMetadata},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fault := gpuEvent(false, "NVLINK_DOWN", tt.entities...)
			fault.Metadata = tt.metadata

			data, err := json.Marshal([]*protos.HealthEvent{fault})
			require.NoError(t, err)

			hem := NewHealthEventsAnnotationMap()
			require.NoError(t, json.Unmarshal(data, hem))
			require.Equal(t, len(tt.entities), hem.Count())

			assert.Zero(t, hem.RemoveEvent(gpuEvent(true, "", gpuSlot("0", "0000:05:00", "GPU-9")...)))
			assert.Zero(t, hem.RemoveEvent(gpuEvent(true, "", gpuSlot("0", "0000:04:00", "GPU-9")...)),
				"a new GPU in the same slot does not clear the old fault")
			assert.Equal(t, len(tt.entities), hem.RemoveEvent(gpuEvent(true, "", gpuSlot("0", "0000:04:00", "GPU-0")...)))
			assert.True(t, hem.IsEmpty())
		})
	}
}

// TestRemoveEvent_OlderCompactedFault_ClearsThroughItsGPUsHealthyEvent: an older fault-quarantine could
// compact a fault down to its GPU UUID and keep the GPU index and PCI address only in its GPU slot metadata,
// which is no longer read. The GPU's full healthy event names the UUID, so it clears the fault. A healthy
// event for another GPU in the same slot does not.
func TestRemoveEvent_OlderCompactedFault_ClearsThroughItsGPUsHealthyEvent(t *testing.T) {
	fault := gpuEvent(false, "NVLINK_DOWN", &protos.Entity{EntityType: "GPU_UUID", EntityValue: "GPU-0"})
	fault.Metadata = map[string]string{
		"nvsentinel.dgxc.nvidia.com/gpu-recovery-slot": `[{"entityType":"GPU","entityValue":"0"},` +
			`{"entityType":"PCI","entityValue":"0000:04:00"}]`,
	}

	data, err := json.Marshal([]*protos.HealthEvent{fault})
	require.NoError(t, err)

	hem := NewHealthEventsAnnotationMap()
	require.NoError(t, json.Unmarshal(data, hem))
	require.Equal(t, 1, hem.Count())

	assert.Zero(t, hem.RemoveEvent(gpuEvent(true, "", gpuSlot("0", "0000:04:00", "GPU-9")...)))
	assert.False(t, hem.IsEmpty())

	assert.Equal(t, 1, hem.RemoveEvent(gpuEvent(true, "", gpuSlot("0", "0000:04:00", "GPU-0")...)))
	assert.True(t, hem.IsEmpty())
}

// TestRemoveEvent_FaultWithoutUUID_ClearsThroughHealthyEventThatAddsUUID: a fault that names no GPU UUID
// clears when a healthy event names its entities and also a UUID. A healthy event for the GPU at another
// PCI address does not clear it.
func TestRemoveEvent_FaultWithoutUUID_ClearsThroughHealthyEventThatAddsUUID(t *testing.T) {
	slotOnly := []*protos.Entity{
		{EntityType: "GPU", EntityValue: "0"},
		{EntityType: "PCI", EntityValue: "0000:04:00"},
	}

	hem := NewHealthEventsAnnotationMap()
	hem.AddOrUpdateEvent(gpuEvent(false, "NVLINK_DOWN", slotOnly...))
	require.Equal(t, 2, hem.Count())

	assert.Zero(t, hem.RemoveEvent(gpuEvent(true, "", gpuSlot("0", "0000:05:00", "GPU-A")...)),
		"a healthy event that names another PCI address must not clear the fault")
	assert.False(t, hem.IsEmpty())

	assert.Equal(t, 2, hem.RemoveEvent(gpuEvent(true, "", gpuSlot("0", "0000:04:00", "GPU-A")...)),
		"a healthy event that names the fault's entities and a UUID clears it")
	assert.True(t, hem.IsEmpty())
}

// TestFaultEntitiesSurviveCompactionAndRoundTrip: compaction can cut a stored fault down to the
// keys it still owns. After that, and after a JSON round trip, matching still uses the entities
// that the monitor reported: a healthy event for another GPU in the same slot does not clear the
// remaining key, and the GPU's own healthy event does. This holds also for a fault that the previous
// release stored without its entities in the metadata.
func TestFaultEntitiesSurviveCompactionAndRoundTrip(t *testing.T) {
	oldGPU := gpuSlot("0", "0000:03:00", "GPU-old")
	uuidKey := HealthEventKey{
		Agent: "gpu-health-monitor", ComponentClass: "GPU", CheckName: "GpuNvlinkWatch", NodeName: "node1",
		Version: 1, EntityType: "GPU_UUID", EntityValue: "GPU-old",
	}

	tests := []struct {
		name string
		// cutDown leaves the fault of oldGPU with only its GPU_UUID key.
		cutDown func(t *testing.T, hem *HealthEventsAnnotationMap)
	}{
		{
			name: "another fault with a new action takes the GPU index and PCI address keys",
			cutDown: func(t *testing.T, hem *HealthEventsAnnotationMap) {
				escalated := gpuEvent(false, "", oldGPU[:2]...)
				escalated.RecommendedAction = protos.RecommendedAction_CONTACT_SUPPORT
				require.True(t, hem.AddOrUpdateEvent(escalated))
			},
		},
		{
			name: "cold-start replay clears the GPU index and PCI address keys",
			cutDown: func(t *testing.T, hem *HealthEventsAnnotationMap) {
				require.Equal(t, 2, hem.RemoveEventFiltered(gpuEvent(true, "", oldGPU...),
					func(key HealthEventKey) bool { return key.EntityType != "GPU_UUID" }))
			},
		},
	}

	for _, previousRelease := range []bool{false, true} {
		for _, tt := range tests {
			name := tt.name
			if previousRelease {
				name = "stored by the previous release: " + name
			}

			t.Run(name, func(t *testing.T) {
				fault := gpuEvent(false, "", oldGPU...)
				fault.RecommendedAction = protos.RecommendedAction_COMPONENT_RESET
				hem := NewHealthEventsAnnotationMap()
				require.True(t, hem.AddOrUpdateEvent(fault))
				_, changed := fault.GetMetadata()[faultEntitiesKey]
				require.False(t, changed, "the caller's event must not be changed")

				if previousRelease {
					hem = storedByPreviousRelease(t, hem)
				}

				tt.cutDown(t, hem)

				encoded, err := json.Marshal(hem)
				require.NoError(t, err)
				restored := NewHealthEventsAnnotationMap()
				require.NoError(t, json.Unmarshal(encoded, restored))

				stored, ok := restored.Events[uuidKey]
				require.True(t, ok, "the GPU_UUID key of the fault must still be stored")
				require.Len(t, stored.EntitiesImpacted, 1, "compaction cuts the stored fault down to its GPU_UUID key")
				require.Len(t, faultEntitiesOf(stored), 3, "the fault's entities must survive compaction")

				restored.RemoveEvent(gpuEvent(true, "", gpuSlot("0", "0000:03:00", "GPU-new")...))
				_, ok = restored.Events[uuidKey]
				assert.True(t, ok, "a healthy event for another GPU must not clear the fault")

				restored.RemoveEvent(gpuEvent(true, "", oldGPU...))
				_, ok = restored.Events[uuidKey]
				assert.False(t, ok, "the GPU's own healthy event must clear the fault")
			})
		}
	}
}

// storedByPreviousRelease returns the annotation as the previous release stored it: without the
// fault entities in the metadata, and loaded from JSON.
func storedByPreviousRelease(t *testing.T, hem *HealthEventsAnnotationMap) *HealthEventsAnnotationMap {
	t.Helper()

	for _, event := range hem.Events {
		delete(event.Metadata, faultEntitiesKey)
	}

	encoded, err := json.Marshal(hem)
	require.NoError(t, err)

	loaded := NewHealthEventsAnnotationMap()
	require.NoError(t, json.Unmarshal(encoded, loaded))

	for _, event := range loaded.Events {
		_, ok := event.GetMetadata()[faultEntitiesKey]
		require.False(t, ok)
	}

	return loaded
}

// TestHolds_Entries_NeedEachKeyWithTheActionOrANewerEntry: a fault is held only when each of its keys has an entry
// with its action, or an entry that newer accepts (ADR-067).
func TestHolds_Entries_NeedEachKeyWithTheActionOrANewerEntry(t *testing.T) {
	gpu := func(index string) *protos.Entity { return &protos.Entity{EntityType: "GPU", EntityValue: index} }
	fault := func(id string, action protos.RecommendedAction, entities ...*protos.Entity) *protos.HealthEvent {
		event := gpuEvent(false, "NVLINK_DOWN", entities...)
		event.Id, event.RecommendedAction = id, action

		return event
	}
	reset, restart := protos.RecommendedAction_COMPONENT_RESET, protos.RecommendedAction_RESTART_VM

	tests := []struct {
		name   string
		stored []*protos.HealthEvent
		event  *protos.HealthEvent
		want   bool
	}{
		{
			name:   "each key with the action",
			stored: []*protos.HealthEvent{fault("older", reset, gpu("0"), gpu("1"))},
			event:  fault("fault", reset, gpu("0"), gpu("1")),
			want:   true,
		},
		{
			name:   "a key missing",
			stored: []*protos.HealthEvent{fault("older", reset, gpu("0"))},
			event:  fault("fault", reset, gpu("0"), gpu("1")),
		},
		{
			name:   "another action with an older entry",
			stored: []*protos.HealthEvent{fault("older", restart, gpu("0"))},
			event:  fault("fault", reset, gpu("0")),
		},
		{
			name:   "another action with a newer entry",
			stored: []*protos.HealthEvent{fault("newer", restart, gpu("0"))},
			event:  fault("fault", reset, gpu("0")),
			want:   true,
		},
		{
			name:   "one key of two with another action",
			stored: []*protos.HealthEvent{fault("older", reset, gpu("0")), fault("older", restart, gpu("1"))},
			event:  fault("fault", reset, gpu("0"), gpu("1")),
		},
		{
			name:   "a check-level event whose key is in the map",
			stored: []*protos.HealthEvent{fault("older", reset)},
			event:  fault("fault", reset),
			want:   true,
		},
		{
			name:   "a check-level event with only an entity key of the check in the map",
			stored: []*protos.HealthEvent{fault("older", reset, gpu("0"))},
			event:  fault("fault", reset),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			hem := NewHealthEventsAnnotationMap()
			for _, stored := range tt.stored {
				require.True(t, hem.AddOrUpdateEvent(stored))
			}

			// The test of the caller: the entry is at least as new as the fault.
			newer := func(entry *protos.HealthEvent) bool { return entry.GetId() == "newer" }

			assert.Equal(t, tt.want, hem.Holds(tt.event, newer))
		})
	}
}

// TestRemoveIf_Predicate_RemovesAndCompacts: RemoveIf removes only the keys that remove accepts. A JSON round trip
// then keeps the other keys and their IDs. It does not restore the removed key of the compound event.
func TestRemoveIf_Predicate_RemovesAndCompacts(t *testing.T) {
	compound := gpuEvent(false, "NVLINK_DOWN",
		&protos.Entity{EntityType: "GPU", EntityValue: "0"}, &protos.Entity{EntityType: "GPU", EntityValue: "1"})
	compound.Id = "uid-1"
	other := unhealthyXIDEventOnGPU("SysLogsXIDError", "79", "2")
	other.Id = "uid-2"

	annotation := NewHealthEventsAnnotationMap()
	require.True(t, annotation.AddOrUpdateEvent(compound))
	require.True(t, annotation.AddOrUpdateEvent(other))

	removed := annotation.RemoveIf(func(key HealthEventKey, entry *protos.HealthEvent) bool {
		return key.EntityValue == "0" && entry.GetId() == "uid-1"
	})
	require.Equal(t, 1, removed)

	encoded, err := json.Marshal(annotation)
	require.NoError(t, err)

	roundTripped := NewHealthEventsAnnotationMap()
	require.NoError(t, json.Unmarshal(encoded, roundTripped))

	ids := make(map[string]string)
	for key, entry := range roundTripped.Events {
		ids[key.CheckName+"/"+key.EntityValue] = entry.GetId()
	}

	assert.Equal(t, map[string]string{"GpuNvlinkWatch/1": "uid-1", "SysLogsXIDError/2": "uid-2"}, ids)

	// The full keys, with their error codes, are the keys that RemoveIf kept.
	idsOf := func(m *HealthEventsAnnotationMap) map[HealthEventKey]string {
		byKey := make(map[HealthEventKey]string, len(m.Events))
		for key, entry := range m.Events {
			byKey[key] = entry.GetId()
		}

		return byKey
	}
	assert.Equal(t, idsOf(annotation), idsOf(roundTripped))
}

// TestUnmarshalJSON_NullEntry_ReturnsError: an annotation with a null entry is a parse error, not a panic.
// Fault-quarantine never writes such an entry, but an edit of the annotation can add one.
func TestUnmarshalJSON_NullEntry_ReturnsError(t *testing.T) {
	event, err := json.Marshal(unhealthyXIDEventOnGPU("SysLogsXIDError", "79", "0"))
	require.NoError(t, err)

	tests := []struct {
		name  string
		value string
	}{
		{name: "only a null entry", value: "[null]"},
		{name: "a null entry after an event", value: "[" + string(event) + ",null]"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.ErrorContains(t, json.Unmarshal([]byte(tt.value), NewHealthEventsAnnotationMap()), "is null")
		})
	}
}

// TestNullEntity_AfterAnEdit_DoesNotPanic: an edit of the annotation can add a null entity. The map reads it as an
// entity with no type and no value, as createEventKeys does, so a join, a release and a recovery do not panic.
func TestNullEntity_AfterAnEdit_DoesNotPanic(t *testing.T) {
	const fault = `{"version":1,"agent":"a","componentClass":"GPU","checkName":"c","nodeName":"n",` +
		`"recommendedAction":15,"entitiesImpacted":[null,{"entityType":"GPU","entityValue":"0"}]}`

	gpus := func(healthy bool, values ...string) *protos.HealthEvent {
		event := &protos.HealthEvent{Version: 1, Agent: "a", ComponentClass: "GPU", CheckName: "c", NodeName: "n",
			IsHealthy: healthy, RecommendedAction: protos.RecommendedAction_RESTART_VM}
		for _, v := range values {
			event.EntitiesImpacted = append(event.EntitiesImpacted, &protos.Entity{EntityType: "GPU", EntityValue: v})
		}

		return event
	}

	tests := []struct {
		name string
		run  func(m *HealthEventsAnnotationMap)
	}{
		{name: "a join of a fault that shares a key", run: func(m *HealthEventsAnnotationMap) {
			m.AddOrUpdateEvent(gpus(false, "0", "1"))
		}},
		{name: "a release of one key", run: func(m *HealthEventsAnnotationMap) {
			m.RemoveIf(func(key HealthEventKey, _ *protos.HealthEvent) bool { return key.EntityValue == "" })
		}},
		{name: "a recovery of one entity", run: func(m *HealthEventsAnnotationMap) { m.RemoveEvent(gpus(true, "0")) }},
		{name: "a fault in the old format", run: func(*HealthEventsAnnotationMap) {
			var event protos.HealthEvent
			require.NoError(t, json.Unmarshal([]byte(fault), &event))
			NewHealthEventsAnnotationMap().AddOrUpdateEvent(&event)
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := NewHealthEventsAnnotationMap()
			require.NoError(t, json.Unmarshal([]byte("["+fault+"]"), m))
			assert.NotPanics(t, func() { tt.run(m) })
		})
	}
}

// TestRemoveEvent_SupersetOfFaultEntities (#2698): a healthy event clears a fault when it names every entity
// of the fault, also when it names more entities. It does not clear a fault that has another value for one of
// its entities, or that has an entity the event does not name.
func TestRemoveEvent_SupersetOfFaultEntities(t *testing.T) {
	e := func(entityType, value string) *protos.Entity {
		return &protos.Entity{EntityType: entityType, EntityValue: value}
	}

	tests := []struct {
		name      string
		fault     []*protos.Entity
		faultCode string
		detail    string // detailEntities metadata of the fault
		healthy   []*protos.Entity
		code      string
		wantClear bool
	}{
		{
			name:      "XID 13 recovery after a GPU reset names only the GPU, not the detail entities",
			fault:     xid13Entities("0000:18:00", "GPU-A"),
			faultCode: "13",
			detail:    "GPC,TPC,SM",
			healthy:   []*protos.Entity{e("PCI", "0000:18:00"), e("GPU_UUID", "GPU-A")},
			wantClear: true,
		},
		{
			name:      "XID 13 recovery for another GPU",
			fault:     xid13Entities("0000:18:00", "GPU-A"),
			faultCode: "13",
			detail:    "GPC,TPC,SM",
			healthy:   []*protos.Entity{e("PCI", "0000:19:00"), e("GPU_UUID", "GPU-B")},
		},
		{
			name:      "XID 13 recovery without the GPU UUID of the fault",
			fault:     xid13Entities("0000:18:00", "GPU-A"),
			faultCode: "13",
			detail:    "GPC,TPC,SM",
			healthy:   []*protos.Entity{e("PCI", "0000:18:00")},
		},
		{
			name:      "XID 13 fault without detailEntities keeps GPC, TPC and SM in its identity",
			fault:     xid13Entities("0000:18:00", "GPU-A"),
			faultCode: "13",
			healthy:   []*protos.Entity{e("PCI", "0000:18:00"), e("GPU_UUID", "GPU-A")},
		},
		{
			name:      "XID 154 recovery with the GPC, TPC and SM of an earlier XID 13",
			fault:     []*protos.Entity{e("PCI", "0000:18:00"), e("GPU_UUID", "GPU-A")},
			healthy:   []*protos.Entity{e("PCI", "0000:18:00"), e("GPU_UUID", "GPU-A"), e("GPC", "0"), e("TPC", "1"), e("SM", "0")},
			wantClear: true,
		},
		{
			name:      "gpu-health-monitor recovery after a restart names the GPU identity",
			fault:     []*protos.Entity{e("GPU", "0")},
			healthy:   gpuSlot("0", "0000:18:00", "GPU-A"),
			wantClear: true,
		},
		{
			name:      "XID 162 cancels XID 163 and names the GPU UUID",
			fault:     []*protos.Entity{e("PCI", "0000:18:00")},
			faultCode: "163",
			healthy:   []*protos.Entity{e("PCI", "0000:18:00"), e("GPU_UUID", "GPU-A")},
			code:      "163",
			wantClear: true,
		},
		{
			name:    "another GPU at the same index",
			fault:   gpuSlot("0", "0000:18:00", "GPU-A"),
			healthy: gpuSlot("0", "0000:19:00", "GPU-B"),
		},
		{
			name:    "another GPU at the same PCI address",
			fault:   gpuSlot("0", "0000:18:00", "GPU-A"),
			healthy: gpuSlot("0", "0000:18:00", "GPU-B"),
		},
		{
			name:    "the same GPU UUID at another index and PCI address",
			fault:   gpuSlot("0", "0000:18:00", "GPU-A"),
			healthy: gpuSlot("1", "0000:19:00", "GPU-A"),
		},
		{
			name:    "fewer entities than the fault",
			fault:   gpuSlot("0", "0000:18:00", "GPU-A"),
			healthy: []*protos.Entity{e("PCI", "0000:18:00"), e("GPU_UUID", "GPU-A")},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			hem := NewHealthEventsAnnotationMap()
			fault := gpuEvent(false, tt.faultCode, tt.fault...)
			if tt.detail != "" {
				fault.Metadata = map[string]string{model.MetadataDetailEntities: tt.detail}
			}

			require.True(t, hem.AddOrUpdateEvent(fault))

			// The fault must match the same way after the annotation is written and read back.
			encoded, err := json.Marshal(hem)
			require.NoError(t, err)
			restored := NewHealthEventsAnnotationMap()
			require.NoError(t, json.Unmarshal(encoded, restored))

			healthy := gpuEvent(true, tt.code, tt.healthy...)
			_, found := restored.GetEvent(healthy)
			assert.Equal(t, tt.wantClear, found, "GetEvent")
			assert.Equal(t, tt.wantClear, restored.HasMatchingEntities(healthy), "HasMatchingEntities")

			removed := restored.RemoveEvent(healthy)
			if tt.wantClear {
				assert.Equal(t, len(tt.fault), removed)
				assert.True(t, restored.IsEmpty())
			} else {
				assert.Zero(t, removed)
				assert.Equal(t, len(tt.fault), restored.Count())
			}
		})
	}
}

// xid13Entities returns the entities of an XID 13 fault as nvhv-health-monitor and syslog-health-monitor send
// it: the GPU, and the GPC, TPC and SM of the error as detail entities.
func xid13Entities(pci, uuid string) []*protos.Entity {
	return []*protos.Entity{
		{EntityType: "PCI", EntityValue: pci}, {EntityType: "GPU_UUID", EntityValue: uuid},
		{EntityType: "GPC", EntityValue: "0"}, {EntityType: "TPC", EntityValue: "1"}, {EntityType: "SM", EntityValue: "0"},
	}
}

// TestRemoveEventFiltered_DetailKeysFollowTheFaultIdentity (#2780): a cold start that keeps the identity keys of
// an XID 13 fault, because a newer fault holds them, also keeps its detail keys. When it accepts the identity
// keys, the detail keys go with them.
func TestRemoveEventFiltered_DetailKeysFollowTheFaultIdentity(t *testing.T) {
	healthy := gpuEvent(true, "", &protos.Entity{EntityType: "PCI", EntityValue: "0000:18:00"},
		&protos.Entity{EntityType: "GPU_UUID", EntityValue: "GPU-A"})

	for _, accept := range []bool{false, true} {
		hem := NewHealthEventsAnnotationMap()
		fault := gpuEvent(false, "13", xid13Entities("0000:18:00", "GPU-A")...)
		fault.Metadata = map[string]string{model.MetadataDetailEntities: "GPC,TPC,SM"}
		require.True(t, hem.AddOrUpdateEvent(fault))

		removed := hem.RemoveEventFiltered(healthy, func(key HealthEventKey) bool {
			require.Contains(t, []string{"PCI", "GPU_UUID"}, key.EntityType, "the filter sees only identity keys")

			return accept
		})

		if accept {
			assert.Equal(t, 5, removed)
			assert.True(t, hem.IsEmpty())
		} else {
			assert.Zero(t, removed)
			assert.Equal(t, 5, hem.Count())
		}
	}
}

// TestAddOrUpdateEvent_RepeatWithDetailEntitiesRefreshesOlderFault (#2780): a monitor release before detail
// entities sent XID 13 without detailEntities, so the stored fault names GPC, TPC and SM as identity entities.
// A repeat with detailEntities refreshes it, and the recovery after a GPU reset then clears it.
func TestAddOrUpdateEvent_RepeatWithDetailEntitiesRefreshesOlderFault(t *testing.T) {
	older := gpuEvent(false, "13", xid13Entities("0000:18:00", "GPU-A")...)
	encoded, err := json.Marshal([]*protos.HealthEvent{older})
	require.NoError(t, err)

	hem := NewHealthEventsAnnotationMap()
	require.NoError(t, json.Unmarshal(encoded, hem))

	healthy := gpuEvent(true, "", &protos.Entity{EntityType: "PCI", EntityValue: "0000:18:00"},
		&protos.Entity{EntityType: "GPU_UUID", EntityValue: "GPU-A"})
	assert.False(t, hem.HasMatchingEntities(healthy), "a fault stored without detailEntities needs GPC, TPC and SM")

	repeat := gpuEvent(false, "13", xid13Entities("0000:18:00", "GPU-A")...)
	repeat.Metadata = map[string]string{model.MetadataDetailEntities: "GPC,TPC,SM"}
	assert.True(t, hem.AddOrUpdateEvent(repeat), "the repeat refreshes the stored fault")
	assert.False(t, hem.AddOrUpdateEvent(repeat), "a second repeat changes nothing")

	assert.Equal(t, 5, hem.RemoveEvent(healthy))
	assert.True(t, hem.IsEmpty())
}

// TestRemoveEvent_CutDownNICFaultFromReleaseBefore2607_Clears: the release before #2607 removed every key that a
// healthy event named and cut each stored fault down to the keys it still held, without recording its
// entities. A NIC port fault cut down to its NIC key clears when its own healthy event arrives after the upgrade.
func TestRemoveEvent_CutDownNICFaultFromReleaseBefore2607_Clears(t *testing.T) {
	nicEvent := func(healthy bool, entities ...*protos.Entity) *protos.HealthEvent {
		return &protos.HealthEvent{
			Version: 1, Agent: "nic-health-monitor", ComponentClass: "NIC", CheckName: "NICPortState",
			NodeName: "node1", IsFatal: !healthy, IsHealthy: healthy, EntitiesImpacted: entities,
		}
	}

	// The annotation as the release before #2607 wrote it.
	data, err := json.Marshal([]*protos.HealthEvent{
		nicEvent(false, &protos.Entity{EntityType: "NIC", EntityValue: "mlx5_1"}),
	})
	require.NoError(t, err)

	hem := NewHealthEventsAnnotationMap()
	require.NoError(t, json.Unmarshal(data, hem))
	require.Equal(t, 1, hem.Count())

	assert.Zero(t, hem.RemoveEvent(nicEvent(true,
		&protos.Entity{EntityType: "NIC", EntityValue: "mlx5_0"}, &protos.Entity{EntityType: "NICPort", EntityValue: "1"})),
		"another NIC's healthy event does not clear the fault")
	assert.Equal(t, 1, hem.RemoveEvent(nicEvent(true,
		&protos.Entity{EntityType: "NIC", EntityValue: "mlx5_1"}, &protos.Entity{EntityType: "NICPort", EntityValue: "1"})))
	assert.True(t, hem.IsEmpty())
}
