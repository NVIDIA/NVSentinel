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
	"encoding/json"
	"sort"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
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
	detail     string // detailEntities metadata
}

// xid13 is an XID 13 fault as nvhv-health-monitor and syslog-health-monitor send it: the GPU, and the
// GPC, TPC and SM of the error as detail entities.
func xid13(pci, uuid, gpc string) event {
	return event{
		entities: []any{
			typedEntity("PCI", pci), typedEntity("GPU_UUID", uuid),
			typedEntity("GPC", gpc), typedEntity("TPC", "1"), typedEntity("SM", "0"),
		},
		errorCodes: []any{"13"},
		detail:     "GPC,TPC,SM",
	}
}

// gpuReset is the recovery of a GPU after a reset: it names only the PCI address and the GPU UUID.
func gpuReset(pci, uuid string) event {
	return event{healthy: true, entities: []any{typedEntity("PCI", pci), typedEntity("GPU_UUID", uuid)}}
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

		if e.detail != "" {
			record.RawEvent["healthevent"].(map[string]any)["metadata"] = map[string]any{
				model.MetadataDetailEntities: e.detail,
			}
		}

		records = append(records, record)
	}

	return records
}

// TestColdStartReplay_MatchesLiveReplay: fault-quarantine applies health events live as they
// arrive. After a restart, cold start rebuilds the same state from the stored events: it replays
// the faults first, then the recoveries, and skips what later events already cleared or took over.
// For each sequence, live replay must leave wantKeys on the node, and cold-start replay must leave
// the same keys. A recovery removes the keys of a fault only when it names every entity of that
// fault (#2698). Extra entities in the recovery do not matter.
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
		// previousRelease: the annotation that the release before #2607 left on the node.
		// Live and cold-start replay both begin from it.
		previousRelease []*protos.HealthEvent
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
			name: "recovery that names part of the fault keeps it",
			events: []event{
				{entities: gpuEntities("0", "P0", "A")},
				{healthy: true, entities: []any{typedEntity("PCI", "P0"), typedEntity("GPU_UUID", "A")}},
			},
			wantKeys: gpu("0", "P0", "A", ""),
		},
		{
			name: "XID 154 recovery with the GPC, TPC and SM of an earlier XID 13 clears the fault",
			events: []event{
				{entities: []any{typedEntity("PCI", "P0"), typedEntity("GPU_UUID", "A")}},
				{healthy: true, entities: []any{
					typedEntity("PCI", "P0"), typedEntity("GPU_UUID", "A"),
					typedEntity("GPC", "0"), typedEntity("TPC", "1"), typedEntity("SM", "0"),
				}},
			},
		},
		{
			name:   "XID 13 recovery after a GPU reset clears the fault without naming its detail entities",
			events: []event{xid13("P0", "A", "0"), gpuReset("P0", "A")},
		},
		{
			name:                 "XID 13 recovery after a GPU reset clears the fault after a fault-quarantine restart",
			events:               []event{xid13("P0", "A", "0"), gpuReset("P0", "A")},
			appliedBeforeRestart: 1,
		},
		{
			name:   "XID 13 recovery clears two faults of the GPU with other detail entities",
			events: []event{xid13("P0", "A", "0"), xid13("P0", "A", "2"), gpuReset("P0", "A")},
		},
		{
			name:     "XID 13 recovery for another GPU keeps the fault",
			events:   []event{xid13("P0", "A", "0"), gpuReset("P1", "B")},
			wantKeys: []string{"PCI:P0:13", "GPU_UUID:A:13", "GPC:0:13", "TPC:1:13", "SM:0:13"},
		},
		{
			name: "XID 13 recovery without the GPU UUID keeps the fault",
			events: []event{
				xid13("P0", "A", "0"),
				{healthy: true, entities: []any{typedEntity("PCI", "P0")}},
			},
			wantKeys: []string{"PCI:P0:13", "GPU_UUID:A:13", "GPC:0:13", "TPC:1:13", "SM:0:13"},
		},
		{
			name:                 "XID 13 recovery after a restart keeps a later fault of the same GPU",
			events:               []event{xid13("P0", "A", "0"), gpuReset("P0", "A"), xid13("P0", "A", "0")},
			appliedBeforeRestart: 1,
			wantKeys:             []string{"PCI:P0:13", "GPU_UUID:A:13", "GPC:0:13", "TPC:1:13", "SM:0:13"},
		},
		{
			name: "XID 13 recoveries after a restart clear a later fault of the GPU with other detail entities",
			events: []event{
				xid13("P0", "A", "0"), gpuReset("P0", "A"), xid13("P0", "A", "2"), gpuReset("P0", "A"),
			},
			appliedBeforeRestart: 1,
		},
		{
			name:                 "XID 13 repeat with detail entities refreshes a fault stored by an older release",
			previousRelease:      []*protos.HealthEvent{withCode(storedFault(xid13Protos("P0", "A")...), "13")},
			events:               []event{xid13("P0", "A", "0"), gpuReset("P0", "A")},
			appliedBeforeRestart: 1,
		},
		{
			name: "recovery after a monitor restart names the GPU identity and clears the fault",
			events: []event{
				{entities: []any{typedEntity("GPU", "0")}},
				{healthy: true, entities: gpuEntities("0", "P0", "A")},
			},
		},
		{
			name: "recovery after a monitor restart clears the fault after a fault-quarantine restart",
			events: []event{
				{entities: []any{typedEntity("GPU", "0")}},
				{healthy: true, entities: gpuEntities("0", "P0", "A")},
			},
			appliedBeforeRestart: 1,
		},
		{
			name: "XID 162 cancels XID 163 and names the GPU UUID",
			events: []event{
				{entities: []any{typedEntity("PCI", "P0")}, errorCodes: []any{"163"}},
				{healthy: true, entities: []any{typedEntity("PCI", "P0"), typedEntity("GPU_UUID", "A")}, errorCodes: []any{"163"}},
			},
		},
		{
			name: "recovery for another GPU at the same index keeps the fault",
			events: []event{
				{entities: gpuEntities("0", "P0", "A")},
				{healthy: true, entities: gpuEntities("0", "P1", "B")},
			},
			wantKeys: gpu("0", "P0", "A", ""),
		},
		{
			name: "recovery for the same GPU UUID at another index and PCI address keeps the fault",
			events: []event{
				{entities: gpuEntities("0", "P0", "A")},
				{healthy: true, entities: gpuEntities("1", "P1", "A")},
			},
			wantKeys: gpu("0", "P0", "A", ""),
		},
		{
			name:            "NIC fault cut down by the release before #2607 clears through its own recovery",
			previousRelease: []*protos.HealthEvent{storedFault(typedProto("NIC", "mlx5_1"))},
			events: []event{
				{healthy: true, entities: []any{typedEntity("NIC", "mlx5_0"), typedEntity("NICPort", "1")}},
				{healthy: true, entities: []any{typedEntity("NIC", "mlx5_1"), typedEntity("NICPort", "1")}},
			},
		},
		{
			name:            "NIC fault cut down by the release before #2607 keeps through another NIC's recovery",
			previousRelease: []*protos.HealthEvent{storedFault(typedProto("NIC", "mlx5_1"))},
			events: []event{
				{healthy: true, entities: []any{typedEntity("NIC", "mlx5_0"), typedEntity("NICPort", "1")}},
			},
			wantKeys: []string{"NIC:mlx5_1:"},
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
			name: "fault that names two GPUs does not clear one GPU at a time",
			events: []event{
				{entities: append(gpuEntities("0", "P0", "A"), gpuEntities("1", "P1", "B")...)},
				{healthy: true, entities: gpuEntities("0", "P0", "A")},
				{healthy: true, entities: gpuEntities("1", "P1", "B")},
			},
			wantKeys: append(gpu("0", "P0", "A", ""), gpu("1", "P1", "B", "")...),
		},
		{
			name: "fault that names two GPUs clears through a recovery that names both",
			events: []event{
				{entities: append(gpuEntities("0", "P0", "A"), gpuEntities("1", "P1", "B")...)},
				{healthy: true, entities: append(gpuEntities("1", "P1", "B"), gpuEntities("0", "P0", "A")...)},
			},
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
			name: "recovery after a restart keeps a replacement's fault that a later partial recovery does not clear",
			events: []event{
				{entities: gpuEntities("0", "P0", "A"), errorCodes: []any{"48"}},
				{healthy: true, entities: gpuEntities("0", "P0", "A"), errorCodes: []any{"48"}},
				{entities: gpuEntities("0", "P0", "B"), errorCodes: []any{"48"}},
				{healthy: true, entities: []any{typedEntity("GPU_UUID", "B")}, errorCodes: []any{"48"}},
			},
			appliedBeforeRestart: 1,
			wantKeys:             gpu("0", "P0", "B", "48"),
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

			live := previousReleaseAnnotation(t, tt.previousRelease)
			for _, record := range records {
				parsed, err := parseStoredRecord(record)
				require.NoError(t, err)

				if parsed.HealthEvent.GetIsHealthy() {
					live.RemoveEvent(parsed.HealthEvent)
				} else {
					live.AddOrUpdateEvent(parsed.HealthEvent)
				}
			}

			cold := previousReleaseAnnotation(t, tt.previousRelease)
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

// previousReleaseAnnotation loads faults from an annotation that the release before #2607 wrote: plain
// events, without the fault entities in their metadata.
func previousReleaseAnnotation(
	t *testing.T,
	faults []*protos.HealthEvent,
) *healthEventsAnnotation.HealthEventsAnnotationMap {
	t.Helper()

	hem := healthEventsAnnotation.NewHealthEventsAnnotationMap()
	if len(faults) == 0 {
		return hem
	}

	data, err := json.Marshal(faults)
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(data, hem))

	return hem
}

// storedFault is a fault of the check that recoveryRecord writes.
func storedFault(entities ...*protos.Entity) *protos.HealthEvent {
	return &protos.HealthEvent{
		Version: 1, Agent: "gpu-health-monitor", ComponentClass: "GPU", CheckName: "GpuNvlinkWatch",
		NodeName: "node-a", IsFatal: true, EntitiesImpacted: entities,
	}
}

func withCode(fault *protos.HealthEvent, code string) *protos.HealthEvent {
	fault.ErrorCode = []string{code}

	return fault
}

// xid13Protos returns the entities of xid13 with GPC 0.
func xid13Protos(pci, uuid string) []*protos.Entity {
	return []*protos.Entity{
		typedProto("PCI", pci), typedProto("GPU_UUID", uuid),
		typedProto("GPC", "0"), typedProto("TPC", "1"), typedProto("SM", "0"),
	}
}

func typedProto(entityType, value string) *protos.Entity {
	return &protos.Entity{EntityType: entityType, EntityValue: value}
}

func annotationKeys(hem *healthEventsAnnotation.HealthEventsAnnotationMap) []string {
	keys := make([]string, 0, len(hem.Events))
	for key := range hem.Events {
		keys = append(keys, key.EntityType+":"+key.EntityValue+":"+key.ErrorCode)
	}

	sort.Strings(keys)

	return keys
}
