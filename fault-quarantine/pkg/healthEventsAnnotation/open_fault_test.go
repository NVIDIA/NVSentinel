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

package healthEventsAnnotation

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
)

// TestHoldsOpenFault_Entries_HoldOnlyWhatFaultQuarantineHolds: node-drainer and fault-remediation parse the
// quarantine annotation with ParseHeldFaults, and they ask HoldsOpenFault about each open fault of a view (ADR-067).
// Each key of the fault needs an entry with its action, or an entry of the same object at or above its seq. One key
// alone does not hold the fault. An empty annotation holds nothing and is no error, so a Node with no annotation
// counts no unmarshal error.
func TestHoldsOpenFault_Entries_HoldOnlyWhatFaultQuarantineHolds(t *testing.T) {
	const (
		object = "0d4b6c3e-2a91-4f7e-b8d5-6c1f0e9a2b47"
		other  = "78ff5c0a-e565-4211-8378-6ddb47ee2a6b"
		// seq is the seq of the open fault, so its event ID is object-5.
		seq = 5
	)

	reset, restart := protos.RecommendedAction_COMPONENT_RESET, protos.RecommendedAction_RESTART_BM
	gpu := &protos.Entity{EntityType: "GPU", EntityValue: "3"}
	pci := &protos.Entity{EntityType: "PCI", EntityValue: "0002:00:03"}

	// event returns XID 79 of the check GpuNvlinkWatch with an event ID, an action and entities.
	event := func(id string, action protos.RecommendedAction, entities ...*protos.Entity) *protos.HealthEvent {
		e := gpuEvent(false, "79", entities...)
		e.Id, e.RecommendedAction = id, action

		return e
	}
	// annotation returns the annotation value that fault-quarantine writes for the entries.
	annotation := func(entries ...*protos.HealthEvent) string {
		held := NewHealthEventsAnnotationMap()
		for _, entry := range entries {
			require.True(t, held.AddOrUpdateEvent(entry))
		}

		value, err := json.Marshal(held)
		require.NoError(t, err)

		return string(value)
	}

	// The open fault has two keys: one for its GPU and one for its PCI address.
	fault := event(object+"-5", reset, gpu, pci)

	tests := []struct {
		name string
		// value is the value of the quarantine annotation.
		value string
		// objectID is the UID of the NodeHealth object of the fault.
		objectID string
		want     bool
		wantErr  bool
	}{
		{name: "same action and an older entry", value: annotation(event(object+"-3", reset, gpu, pci)),
			objectID: object, want: true},
		{name: "another action and an own entry at the seq", value: annotation(event(object+"-5", restart, gpu, pci)),
			objectID: object, want: true},
		{name: "another action and an own entry above the seq",
			value: annotation(event(object+"-7", restart, gpu, pci)), objectID: object, want: true},
		{name: "another action and an own entry below the seq",
			value: annotation(event(object+"-4", restart, gpu, pci)), objectID: object},
		{name: "another action and an entry of another object",
			value: annotation(event(other+"-9", restart, gpu, pci)), objectID: object},
		{name: "another action and an entry of a database",
			value: annotation(event("65f0c3a1e4b0d2a7c9e1f3b5", restart, gpu, pci)), objectID: object},
		{name: "a missing key", value: annotation(event(object+"-3", reset, gpu)), objectID: object},
		{name: "an empty object ID", value: annotation(event(object+"-3", reset, gpu, pci))},
		{name: "no annotation", objectID: object},
		{name: "an empty array", value: "[]", objectID: object},
		{name: "a value that is not an array of events", value: `{"agent":`, objectID: object, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			held, err := ParseHeldFaults(tt.value)
			if tt.wantErr {
				require.Error(t, err)
				assert.Nil(t, held)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.want, held.HoldsOpenFault(tt.objectID, seq, fault))
		})
	}
}
