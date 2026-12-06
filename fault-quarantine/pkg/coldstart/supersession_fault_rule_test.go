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

// event is one health event in the store, in the order the events arrived.
type event struct {
	healthy    bool
	entities   []any
	errorCodes []any
}

// storeRecords turns events into store records, one minute apart, in the given order.
func storeRecords(events []event) []datastore.HealthEventWithStatus {
	base := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	records := make([]datastore.HealthEventWithStatus, 0, len(events))

	for i, e := range events {
		record := recoveryRecord(base.Add(time.Duration(i)*time.Minute), e.healthy, e.entities)
		if len(e.errorCodes) > 0 {
			record = withErrorCodes(record, e.errorCodes...)
		}

		records = append(records, record)
	}

	return records
}

// TestColdStartReplay_MatchesLiveReplay: fault-quarantine applies health events live as they
// arrive. After a restart, cold start rebuilds the same state from the stored events: it replays
// the faults first, then the recoveries, and skips what later events already cleared or took over.
// For each sequence, live replay must leave wantKeys on the node, and cold-start replay must leave
// the same keys. A recovery removes a key of a fault only when every entity that the recovery
// names belongs to that fault.
func TestColdStartReplay_MatchesLiveReplay(t *testing.T) {
	gpu := func(index, pci, uuid, errorCode string) []string {
		return []string{"GPU:" + index + ":" + errorCode, "PCI:" + pci + ":" + errorCode, "GPU_UUID:" + uuid + ":" + errorCode}
	}

	tests := []struct {
		name   string
		events []event
		// appliedBeforeRestart: how many of the first events fault-quarantine applied live
		// before it restarted. Cold start begins from their annotation and replays the rest.
		appliedBeforeRestart int
		// wantKeys: the annotation keys left on the node, as entityType:entityValue:errorCode.
		wantKeys []string
	}{
		{
			name: "faulty GPU swaps slots with a healthy GPU and keeps its fault",
			events: []event{
				{entities: gpuEntities("0", "P0", "G")},
				{entities: gpuEntities("1", "P1", "G")},
				{healthy: true, entities: gpuEntities("0", "P0", "G")},
				{healthy: true, entities: gpuEntities("1", "P1", "H")},
			},
			wantKeys: gpu("1", "P1", "G", ""),
		},
		{
			name: "recovery with the fault's entities clears it",
			events: []event{
				{entities: gpuEntities("0", "P0", "A")},
				{healthy: true, entities: gpuEntities("0", "P0", "A")},
			},
		},
		{
			name: "recovery that names part of the fault clears only that part",
			events: []event{
				{entities: gpuEntities("0", "P0", "A")},
				{healthy: true, entities: []any{typedEntity("PCI", "P0"), typedEntity("GPU_UUID", "A")}},
			},
			wantKeys: []string{"GPU:0:"},
		},
		{
			name: "replaced GPU's recovery keeps the faulty replacement's fault",
			events: []event{
				{entities: gpuEntities("0", "P0", "A")},
				{entities: gpuEntities("0", "P0", "B")},
				{healthy: true, entities: gpuEntities("0", "P0", "A")},
			},
			wantKeys: gpu("0", "P0", "B", ""),
		},
		{
			name: "fault that names two GPUs clears one GPU at a time",
			events: []event{
				{entities: append(gpuEntities("0", "P0", "A"), gpuEntities("1", "P1", "B")...)},
				{healthy: true, entities: gpuEntities("0", "P0", "A")},
			},
			wantKeys: gpu("1", "P1", "B", ""),
		},
		{
			name: "later fault takes over the entities it shares with an earlier fault",
			events: []event{
				{entities: gpuEntities("0", "P0", "A")},
				{entities: gpuEntities("1", "P0", "A")},
				{healthy: true, entities: gpuEntities("0", "P0", "A")},
			},
			wantKeys: gpu("1", "P0", "A", ""),
		},
		{
			name: "moved GPU recovers through its old entities",
			events: []event{
				{entities: gpuEntities("0", "P0", "A")},
				{healthy: true, entities: gpuEntities("0", "P0", "A")},
				{entities: gpuEntities("1", "P1", "B")},
			},
			wantKeys: gpu("1", "P1", "B", ""),
		},
		{
			name: "earlier recovery still clears when a later recovery names the same slot",
			events: []event{
				{entities: gpuEntities("0", "P0", "A")},
				{healthy: true, entities: gpuEntities("0", "P0", "A")},
				{healthy: true, entities: gpuEntities("0", "P0", "B")},
			},
		},
		{
			name: "recovery after a restart still clears when a later recovery names the same slot",
			events: []event{
				{entities: gpuEntities("0", "P0", "A")},
				{healthy: true, entities: gpuEntities("0", "P0", "A")},
				{healthy: true, entities: gpuEntities("0", "P0", "B")},
			},
			appliedBeforeRestart: 1,
		},
		{
			name: "recovery after a restart clears when a replacement faults and recovers later",
			events: []event{
				{entities: gpuEntities("0", "P0", "A"), errorCodes: []any{"48"}},
				{healthy: true, entities: gpuEntities("0", "P0", "A"), errorCodes: []any{"48"}},
				{entities: gpuEntities("0", "P0", "B"), errorCodes: []any{"48"}},
				{healthy: true, entities: gpuEntities("0", "P0", "B"), errorCodes: []any{"48"}},
			},
			appliedBeforeRestart: 1,
		},
		{
			name: "recovery after a restart keeps a later replacement's fault",
			events: []event{
				{entities: gpuEntities("0", "P0", "A"), errorCodes: []any{"48"}},
				{healthy: true, entities: gpuEntities("0", "P0", "A"), errorCodes: []any{"48"}},
				{entities: gpuEntities("0", "P0", "B"), errorCodes: []any{"48"}},
			},
			appliedBeforeRestart: 1,
			wantKeys:             gpu("0", "P0", "B", "48"),
		},
		{
			name: "recovery after a restart keeps what a later partial recovery left of a replacement's fault",
			events: []event{
				{entities: gpuEntities("0", "P0", "A"), errorCodes: []any{"48"}},
				{healthy: true, entities: gpuEntities("0", "P0", "A"), errorCodes: []any{"48"}},
				{entities: gpuEntities("0", "P0", "B"), errorCodes: []any{"48"}},
				{healthy: true, entities: []any{typedEntity("GPU_UUID", "B")}, errorCodes: []any{"48"}},
			},
			appliedBeforeRestart: 1,
			wantKeys:             []string{"GPU:0:48", "PCI:P0:48"},
		},
		{
			name: "recovery after a restart clears when a moved GPU faults and recovers later",
			events: []event{
				{entities: gpuEntities("0", "P0", "A")},
				{healthy: true, entities: gpuEntities("0", "P0", "A")},
				{entities: gpuEntities("1", "P1", "A")},
				{healthy: true, entities: gpuEntities("1", "P1", "A")},
			},
			appliedBeforeRestart: 1,
		},
		{
			name: "check-wide recovery after a restart clears when a later fault recovers",
			events: []event{
				{entities: gpuEntities("0", "P0", "A")},
				{healthy: true},
				{entities: gpuEntities("0", "P0", "B")},
				{healthy: true, entities: gpuEntities("0", "P0", "B")},
			},
			appliedBeforeRestart: 1,
		},
		{
			name: "recovery without entities clears the whole check",
			events: []event{
				{entities: gpuEntities("0", "P0", "A")},
				{entities: gpuEntities("1", "P1", "B")},
				{healthy: true},
			},
		},
		{
			name: "recovery for another error code keeps the fault",
			events: []event{
				{entities: gpuEntities("0", "P0", "A"), errorCodes: []any{"79"}},
				{entities: gpuEntities("0", "P0", "A"), errorCodes: []any{"48"}},
				{healthy: true, entities: gpuEntities("0", "P0", "A"), errorCodes: []any{"48"}},
			},
			wantKeys: gpu("0", "P0", "A", "79"),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			records := storeRecords(tt.events)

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
			for _, record := range records[:tt.appliedBeforeRestart] {
				parsed, err := parseStoredRecord(record)
				require.NoError(t, err)

				if parsed.HealthEvent.GetIsHealthy() {
					cold.RemoveEvent(parsed.HealthEvent)
				} else {
					cold.AddOrUpdateEvent(parsed.HealthEvent)
				}
			}

			resolver := newSupersessionResolver(&latestEventStoreStub{events: records}, records[len(records)-1].CreatedAt)

			for _, healthyPass := range []bool{false, true} {
				for _, record := range records[tt.appliedBeforeRestart:] {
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

			want := append([]string{}, tt.wantKeys...)
			sort.Strings(want)
			assert.Equal(t, want, annotationKeys(live), "live replay")
			assert.Equal(t, want, annotationKeys(cold), "cold-start replay")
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
