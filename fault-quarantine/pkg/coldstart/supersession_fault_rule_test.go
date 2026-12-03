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

package coldstart

import (
	"context"
	"sort"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/healthEventsAnnotation"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
	"github.com/nvidia/nvsentinel/store-client/pkg/utils"
)

func typedEntity(entityType, value string) map[string]any {
	return map[string]any{"entityType": entityType, "entityValue": value}
}

func gpuEntities(index, pci, uuid string) []any {
	return []any{typedEntity("GPU", index), typedEntity("PCI", pci), typedEntity("GPU_UUID", uuid)}
}

type stepEvent struct {
	healthy  bool
	entities []any
	codes    []any
}

func recordsFor(steps []stepEvent) []datastore.HealthEventWithStatus {
	base := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	records := make([]datastore.HealthEventWithStatus, 0, len(steps))

	for i, step := range steps {
		record := recoveryRecord(base.Add(time.Duration(i)*time.Minute), step.healthy, step.entities)
		if len(step.codes) > 0 {
			record = withErrorCodes(record, step.codes...)
		}

		records = append(records, record)
	}

	return records
}

// TestSupersessionResolver_FaultRule checks which effects of the first event cold start
// still replays after the newer events, under the same rule as live matching: a newer
// recovery clears a fault's effects only when every entity it names belongs to that fault.
func TestSupersessionResolver_FaultRule(t *testing.T) {
	tests := []struct {
		name           string
		steps          []stepEvent
		wantSuperseded bool
		allowed        [][2]string
		notAllowed     [][2]string
	}{
		{
			name: "faulty GPU that swapped slots keeps its fault after the old-entity recoveries",
			steps: []stepEvent{
				{entities: gpuEntities("1", "P1", "G")},
				{healthy: true, entities: gpuEntities("0", "P0", "G")},
				{healthy: true, entities: gpuEntities("1", "P1", "H")},
			},
			allowed: [][2]string{{"GPU", "1"}, {"PCI", "P1"}, {"GPU_UUID", "G"}},
		},
		{
			name: "recovery with the fault's entities clears it",
			steps: []stepEvent{
				{entities: gpuEntities("0", "P0", "A")},
				{healthy: true, entities: gpuEntities("0", "P0", "A")},
			},
			wantSuperseded: true,
		},
		{
			name: "recovery that names part of the fault clears only that part",
			steps: []stepEvent{
				{entities: gpuEntities("0", "P0", "A")},
				{healthy: true, entities: []any{typedEntity("PCI", "P0"), typedEntity("GPU_UUID", "A")}},
			},
			allowed:    [][2]string{{"GPU", "0"}},
			notAllowed: [][2]string{{"PCI", "P0"}, {"GPU_UUID", "A"}},
		},
		{
			name: "compound fault clears one device at a time",
			steps: []stepEvent{
				{entities: append(gpuEntities("0", "P0", "A"), gpuEntities("1", "P1", "B")...)},
				{healthy: true, entities: gpuEntities("0", "P0", "A")},
			},
			allowed:    [][2]string{{"GPU", "1"}, {"PCI", "P1"}, {"GPU_UUID", "B"}},
			notAllowed: [][2]string{{"GPU", "0"}, {"PCI", "P0"}, {"GPU_UUID", "A"}},
		},
		{
			name: "recovery for a replaced GPU does not clear the new GPU's fault",
			steps: []stepEvent{
				{entities: gpuEntities("0", "P0", "B")},
				{healthy: true, entities: gpuEntities("0", "P0", "A")},
			},
			allowed: [][2]string{{"GPU", "0"}, {"PCI", "P0"}, {"GPU_UUID", "B"}},
		},
		{
			name: "newer fault takes over the shared effects of an older fault",
			steps: []stepEvent{
				{entities: gpuEntities("0", "P0", "A")},
				{entities: gpuEntities("1", "P0", "A")},
			},
			allowed:    [][2]string{{"GPU", "0"}},
			notAllowed: [][2]string{{"PCI", "P0"}, {"GPU_UUID", "A"}},
		},
		{
			name: "recovery without entities clears the check",
			steps: []stepEvent{
				{entities: gpuEntities("0", "P0", "A")},
				{healthy: true},
			},
			wantSuperseded: true,
		},
		{
			name: "recovery for another error code keeps the fault",
			steps: []stepEvent{
				{entities: gpuEntities("0", "P0", "A"), codes: []any{"79"}},
				{healthy: true, entities: gpuEntities("0", "P0", "A"), codes: []any{"48"}},
			},
			allowed: [][2]string{{"GPU", "0"}, {"PCI", "P0"}, {"GPU_UUID", "A"}},
		},
		{
			name: "older recovery is replayed although a newer recovery names the same entities",
			steps: []stepEvent{
				{healthy: true, entities: gpuEntities("0", "P0", "A")},
				{healthy: true, entities: gpuEntities("0", "P0", "B")},
			},
			allowed: [][2]string{{"GPU", "0"}, {"PCI", "P0"}, {"GPU_UUID", "A"}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			records := recordsFor(tt.steps)
			store := &latestEventStoreStub{events: records}
			parsed, err := parseStoredRecord(records[0])
			require.NoError(t, err)

			superseded, effects, err := newSupersessionResolver(store, records[len(records)-1].CreatedAt).resolve(
				context.Background(), parsed, records[0].CreatedAt, "event-id")
			require.NoError(t, err)
			assert.Equal(t, tt.wantSuperseded, superseded)

			ctx := withRecoveryEffects(context.Background(), effects)
			code := ""
			if len(tt.steps[0].codes) > 0 {
				code = tt.steps[0].codes[0].(string)
			}

			for _, e := range tt.allowed {
				assert.True(t, ShouldRecoverEffect(ctx, e[0], e[1], code), "%s:%s must be replayed", e[0], e[1])
			}

			for _, e := range tt.notAllowed {
				assert.False(t, ShouldRecoverEffect(ctx, e[0], e[1], code), "%s:%s must not be replayed", e[0], e[1])
			}
		})
	}
}

// TestColdStartReplay_MatchesLiveReplay replays the same events once live, in order, and once
// as cold start does: faults first, then recoveries, each filtered by its supersession. Both
// must leave the same annotation keys.
func TestColdStartReplay_MatchesLiveReplay(t *testing.T) {
	tests := []struct {
		name  string
		steps []stepEvent
	}{
		{
			name: "faulty GPU swaps slots with a healthy GPU",
			steps: []stepEvent{
				{entities: gpuEntities("0", "P0", "G")},
				{entities: gpuEntities("1", "P1", "G")},
				{healthy: true, entities: gpuEntities("0", "P0", "G")},
				{healthy: true, entities: gpuEntities("1", "P1", "H")},
			},
		},
		{
			name: "replaced GPU with a faulty replacement",
			steps: []stepEvent{
				{entities: gpuEntities("0", "P0", "A")},
				{entities: gpuEntities("0", "P0", "B")},
				{healthy: true, entities: gpuEntities("0", "P0", "A")},
			},
		},
		{
			name: "compound fault recovers one device at a time",
			steps: []stepEvent{
				{entities: append(gpuEntities("0", "P0", "A"), gpuEntities("1", "P1", "B")...)},
				{healthy: true, entities: gpuEntities("0", "P0", "A")},
			},
		},
		{
			name: "moved GPU recovers through its old entities",
			steps: []stepEvent{
				{entities: gpuEntities("0", "P0", "A")},
				{healthy: true, entities: gpuEntities("0", "P0", "A")},
				{entities: gpuEntities("1", "P1", "B")},
			},
		},
		{
			name: "error codes scope the recovery",
			steps: []stepEvent{
				{entities: gpuEntities("0", "P0", "A"), codes: []any{"79"}},
				{entities: gpuEntities("0", "P0", "A"), codes: []any{"48"}},
				{healthy: true, entities: gpuEntities("0", "P0", "A"), codes: []any{"48"}},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			records := recordsFor(tt.steps)

			live := healthEventsAnnotation.NewHealthEventsAnnotationMap()
			for _, record := range records {
				parsed, err := parseStoredRecord(record)
				require.NoError(t, err)

				if parsed.HealthEvent.GetIsHealthy() {
					live.RemoveEvent(parsed.HealthEvent)
				} else {
					live.AddOrUpdateEvent(parsed.HealthEvent)
				}
			}

			cold := healthEventsAnnotation.NewHealthEventsAnnotationMap()
			resolver := newSupersessionResolver(&latestEventStoreStub{events: records}, records[len(records)-1].CreatedAt)

			for _, healthyPass := range []bool{false, true} {
				for _, record := range records {
					parsed, err := parseStoredRecord(record)
					require.NoError(t, err)

					if parsed.HealthEvent.GetIsHealthy() != healthyPass {
						continue
					}

					documentID, err := utils.ExtractDocumentID(record.RawEvent)
					require.NoError(t, err)

					superseded, effects, err := resolver.resolve(context.Background(), parsed, record.CreatedAt, documentID)
					require.NoError(t, err)

					if superseded {
						continue
					}

					ctx := withRecoveryEffects(context.Background(), effects)
					keep := func(key healthEventsAnnotation.HealthEventKey) bool {
						return ShouldRecoverEffect(ctx, key.EntityType, key.EntityValue, key.ErrorCode)
					}

					if healthyPass {
						cold.RemoveEventFiltered(parsed.HealthEvent, keep)
					} else {
						cold.AddOrUpdateEventFiltered(parsed.HealthEvent, keep)
					}
				}
			}

			assert.Equal(t, annotationKeys(live), annotationKeys(cold))
		})
	}
}

func annotationKeys(hem *healthEventsAnnotation.HealthEventsAnnotationMap) []string {
	keys := make([]string, 0, len(hem.Events))
	for key := range hem.Events {
		keys = append(keys, key.EntityType+":"+key.EntityValue+":"+key.ErrorCode)
	}

	sort.Strings(keys)

	return keys
}
