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

package dedup

import (
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	pb "github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
)

func withNow(now func() time.Time) trackerOption {
	return func(t *tracker) {
		if now != nil {
			t.now = now
		}
	}
}

func TestKey(t *testing.T) {
	tests := []struct {
		name  string
		left  *pb.HealthEvent
		right *pb.HealthEvent
		equal bool
	}{
		{
			name: "canonicalizes entity and error code order",
			left: &pb.HealthEvent{
				NodeName:  "node-a",
				CheckName: "SysLogsXIDError",
				ErrorCode: []string{"79", "31"},
				EntitiesImpacted: []*pb.Entity{
					{EntityType: "gpu", EntityValue: "GPU-1"},
					{EntityType: "pci", EntityValue: "0000:b3:00.0"},
				},
			},
			right: &pb.HealthEvent{
				NodeName:  "node-a",
				CheckName: "SysLogsXIDError",
				ErrorCode: []string{"31", "79"},
				EntitiesImpacted: []*pb.Entity{
					{EntityType: "pci", EntityValue: "0000:b3:00.0"},
					{EntityType: "gpu", EntityValue: "GPU-1"},
				},
			},
			equal: true,
		},
		{
			name: "includes check name",
			left: &pb.HealthEvent{
				NodeName:         "node-a",
				CheckName:        "InfiniBandStateCheck",
				EntitiesImpacted: []*pb.Entity{{EntityType: "port", EntityValue: "mlx5_0/1"}},
			},
			right: &pb.HealthEvent{
				NodeName:         "node-a",
				CheckName:        "InfiniBandDegradationCheck",
				EntitiesImpacted: []*pb.Entity{{EntityType: "port", EntityValue: "mlx5_0/1"}},
			},
			equal: false,
		},
		{
			name: "includes health state",
			left: &pb.HealthEvent{
				NodeName:         "node-a",
				CheckName:        "InfiniBandStateCheck",
				EntitiesImpacted: []*pb.Entity{{EntityType: "port", EntityValue: "mlx5_0/1"}},
			},
			right: &pb.HealthEvent{
				NodeName:         "node-a",
				CheckName:        "InfiniBandStateCheck",
				IsHealthy:        true,
				EntitiesImpacted: []*pb.Entity{{EntityType: "port", EntityValue: "mlx5_0/1"}},
			},
			equal: false,
		},
		{
			name: "includes recommended action",
			left: &pb.HealthEvent{
				NodeName:          "node-a",
				CheckName:         "SysLogsXIDError",
				ErrorCode:         []string{"154"},
				RecommendedAction: pb.RecommendedAction_CONTACT_SUPPORT,
				EntitiesImpacted:  []*pb.Entity{{EntityType: "gpu", EntityValue: "GPU-1"}},
			},
			right: &pb.HealthEvent{
				NodeName:          "node-a",
				CheckName:         "SysLogsXIDError",
				ErrorCode:         []string{"154"},
				RecommendedAction: pb.RecommendedAction_COMPONENT_RESET,
				EntitiesImpacted:  []*pb.Entity{{EntityType: "gpu", EntityValue: "GPU-1"}},
			},
			equal: false,
		},
		{
			name: "includes custom recommended action for CUSTOM",
			left: &pb.HealthEvent{
				NodeName:                "node-a",
				CheckName:               "SysLogsXIDError",
				ErrorCode:               []string{"154"},
				RecommendedAction:       pb.RecommendedAction_CUSTOM,
				CustomRecommendedAction: "ACTION_A",
				EntitiesImpacted:        []*pb.Entity{{EntityType: "gpu", EntityValue: "GPU-1"}},
			},
			right: &pb.HealthEvent{
				NodeName:                "node-a",
				CheckName:               "SysLogsXIDError",
				ErrorCode:               []string{"154"},
				RecommendedAction:       pb.RecommendedAction_CUSTOM,
				CustomRecommendedAction: "ACTION_B",
				EntitiesImpacted:        []*pb.Entity{{EntityType: "gpu", EntityValue: "GPU-1"}},
			},
			equal: false,
		},
		{
			name: "matches repeated custom recommended action",
			left: &pb.HealthEvent{
				NodeName:                "node-a",
				CheckName:               "SysLogsXIDError",
				ErrorCode:               []string{"154"},
				RecommendedAction:       pb.RecommendedAction_CUSTOM,
				CustomRecommendedAction: "ACTION_A",
				EntitiesImpacted:        []*pb.Entity{{EntityType: "gpu", EntityValue: "GPU-1"}},
			},
			right: &pb.HealthEvent{
				NodeName:                "node-a",
				CheckName:               "SysLogsXIDError",
				ErrorCode:               []string{"154"},
				RecommendedAction:       pb.RecommendedAction_CUSTOM,
				CustomRecommendedAction: "ACTION_A",
				EntitiesImpacted:        []*pb.Entity{{EntityType: "gpu", EntityValue: "GPU-1"}},
			},
			equal: true,
		},
		{
			name: "includes escalation ladder",
			left: &pb.HealthEvent{
				NodeName:          "node-a",
				CheckName:         "SysLogsXIDError",
				ErrorCode:         []string{"154"},
				RecommendedAction: pb.RecommendedAction_USE_ESCALATION_LADDER,
				EscalationActions: []string{"COMPONENT_RESET", "RESTART_BM"},
				EntitiesImpacted:  []*pb.Entity{{EntityType: "gpu", EntityValue: "GPU-1"}},
			},
			right: &pb.HealthEvent{
				NodeName:          "node-a",
				CheckName:         "SysLogsXIDError",
				ErrorCode:         []string{"154"},
				RecommendedAction: pb.RecommendedAction_USE_ESCALATION_LADDER,
				EscalationActions: []string{"RESTART_BM", "COMPONENT_RESET"},
				EntitiesImpacted:  []*pb.Entity{{EntityType: "gpu", EntityValue: "GPU-1"}},
			},
			equal: false,
		},
		{
			name: "matches repeated escalation ladder",
			left: &pb.HealthEvent{
				NodeName:          "node-a",
				CheckName:         "SysLogsXIDError",
				ErrorCode:         []string{"154"},
				RecommendedAction: pb.RecommendedAction_USE_ESCALATION_LADDER,
				EscalationActions: []string{"COMPONENT_RESET", "RESTART_BM"},
				EntitiesImpacted:  []*pb.Entity{{EntityType: "gpu", EntityValue: "GPU-1"}},
			},
			right: &pb.HealthEvent{
				NodeName:          "node-a",
				CheckName:         "SysLogsXIDError",
				ErrorCode:         []string{"154"},
				RecommendedAction: pb.RecommendedAction_USE_ESCALATION_LADDER,
				EscalationActions: []string{"COMPONENT_RESET", "RESTART_BM"},
				EntitiesImpacted:  []*pb.Entity{{EntityType: "gpu", EntityValue: "GPU-1"}},
			},
			equal: true,
		},
		{
			name: "includes processing strategy",
			left: &pb.HealthEvent{
				NodeName:           "node-a",
				CheckName:          "SysLogsXIDError",
				ErrorCode:          []string{"79"},
				ProcessingStrategy: pb.ProcessingStrategy_STORE_ONLY,
				EntitiesImpacted:   []*pb.Entity{{EntityType: "gpu", EntityValue: "GPU-1"}},
			},
			right: &pb.HealthEvent{
				NodeName:           "node-a",
				CheckName:          "SysLogsXIDError",
				ErrorCode:          []string{"79"},
				ProcessingStrategy: pb.ProcessingStrategy_EXECUTE_REMEDIATION,
				EntitiesImpacted:   []*pb.Entity{{EntityType: "gpu", EntityValue: "GPU-1"}},
			},
			equal: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.equal {
				assert.Equal(t,
					keyWithHealthState(tt.left, tt.left.GetIsHealthy()),
					keyWithHealthState(tt.right, tt.right.GetIsHealthy()))
			} else {
				assert.NotEqual(t,
					keyWithHealthState(tt.left, tt.left.GetIsHealthy()),
					keyWithHealthState(tt.right, tt.right.GetIsHealthy()))
			}
		})
	}
}

func TestTrackerDeduplicatesWithinTTLAndReemitsAfterExpiry(t *testing.T) {
	now := time.Date(2026, 5, 14, 9, 0, 0, 0, time.UTC)
	tracker := newTracker(3*time.Minute, withNow(func() time.Time { return now }))
	event := &pb.HealthEvent{NodeName: "node-a", CheckName: "SysLogsXIDError", ErrorCode: []string{"79"}}

	require.False(t, tracker.checkAndMark(event))
	assert.True(t, tracker.checkAndMark(event))

	now = now.Add(3 * time.Minute)

	assert.False(t, tracker.checkAndMark(event))
	assert.Len(t, tracker.seen, 1)
}

func TestTrackerCheckAndMarkIsAtomic(t *testing.T) {
	now := time.Date(2026, 5, 14, 9, 0, 0, 0, time.UTC)
	tracker := newTracker(3*time.Minute, withNow(func() time.Time { return now }))
	event := &pb.HealthEvent{NodeName: "node-a", CheckName: "SysLogsXIDError", ErrorCode: []string{"79"}}

	const workers = 32

	var uniqueCount atomic.Int32
	var wg sync.WaitGroup

	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			if !tracker.checkAndMark(event) {
				uniqueCount.Add(1)
			}
		}()
	}
	wg.Wait()

	assert.Equal(t, int32(1), uniqueCount.Load())
}

func TestTrackerEvictExpiredRemovesStaleEntries(t *testing.T) {
	now := time.Date(2026, 5, 14, 9, 0, 0, 0, time.UTC)
	tracker := newTracker(3*time.Minute, withNow(func() time.Time { return now }))
	stale := &pb.HealthEvent{NodeName: "node-a", CheckName: "SysLogsXIDError", ErrorCode: []string{"79"}}
	fresh := &pb.HealthEvent{NodeName: "node-a", CheckName: "SysLogsSXIDError", ErrorCode: []string{"95"}}

	require.False(t, tracker.checkAndMark(stale))
	now = now.Add(2 * time.Minute)
	require.False(t, tracker.checkAndMark(fresh))
	now = now.Add(90 * time.Second)

	tracker.evictExpired()

	assert.False(t, tracker.checkAndMark(stale))
	assert.True(t, tracker.checkAndMark(fresh))
}

func TestClearUnhealthyCounterpart(t *testing.T) {
	now := time.Date(2026, 5, 14, 9, 0, 0, 0, time.UTC)
	tracker := newTracker(3*time.Minute, withNow(func() time.Time { return now }))
	unhealthy := &pb.HealthEvent{
		NodeName:  "node-a",
		CheckName: "SysLogsXIDError",
		ErrorCode: []string{"79"},
		EntitiesImpacted: []*pb.Entity{
			{EntityType: "gpu", EntityValue: "GPU-1"},
		},
	}
	healthy := &pb.HealthEvent{
		NodeName:  unhealthy.NodeName,
		CheckName: unhealthy.CheckName,
		ErrorCode: append([]string(nil), unhealthy.ErrorCode...),
		IsHealthy: true,
		EntitiesImpacted: []*pb.Entity{
			{EntityType: "gpu", EntityValue: "GPU-1"},
		},
	}

	require.False(t, tracker.checkAndMark(unhealthy))
	require.False(t, tracker.checkAndMark(healthy))

	require.True(t, tracker.checkAndMark(unhealthy))
	require.True(t, tracker.checkAndMark(healthy))

	cleared := tracker.clearUnhealthyCounterpart(healthy)

	assert.True(t, cleared)
	assert.False(t, tracker.checkAndMark(unhealthy))
	assert.True(t, tracker.checkAndMark(healthy))
}

func TestClearUnhealthyCounterpartWithCheckLevelHealthyEvent(t *testing.T) {
	now := time.Date(2026, 5, 14, 9, 0, 0, 0, time.UTC)
	tracker := newTracker(3*time.Minute, withNow(func() time.Time { return now }))
	unhealthy := &pb.HealthEvent{
		NodeName:           "node-a",
		CheckName:          "GpuDcgmConnectivityFailure",
		ErrorCode:          []string{"DCGM_CONNECTIVITY_ERROR"},
		ProcessingStrategy: pb.ProcessingStrategy_EXECUTE_REMEDIATION,
	}
	healthy := &pb.HealthEvent{
		NodeName:           unhealthy.NodeName,
		CheckName:          unhealthy.CheckName,
		IsHealthy:          true,
		ProcessingStrategy: unhealthy.ProcessingStrategy,
	}

	require.False(t, tracker.checkAndMark(unhealthy))
	require.False(t, tracker.checkAndMark(healthy))

	require.True(t, tracker.checkAndMark(unhealthy))
	require.True(t, tracker.checkAndMark(healthy))

	cleared := tracker.clearUnhealthyCounterpart(healthy)

	assert.True(t, cleared)
	assert.False(t, tracker.checkAndMark(unhealthy))
	assert.True(t, tracker.checkAndMark(healthy))
}

func TestClearUnhealthyCounterpartClearsEveryRecommendedAction(t *testing.T) {
	tracker := newTracker(time.Minute)
	event := func(action pb.RecommendedAction, customAction string, isHealthy bool) *pb.HealthEvent {
		return &pb.HealthEvent{
			NodeName:                "node-a",
			CheckName:               "SysLogsXIDError",
			ErrorCode:               []string{"154"},
			RecommendedAction:       action,
			CustomRecommendedAction: customAction,
			IsHealthy:               isHealthy,
			EntitiesImpacted:        []*pb.Entity{{EntityType: "gpu", EntityValue: "GPU-1"}},
		}
	}

	require.False(t, tracker.checkAndMark(event(pb.RecommendedAction_CONTACT_SUPPORT, "", false)))
	require.False(t, tracker.checkAndMark(event(pb.RecommendedAction_COMPONENT_RESET, "", false)))
	require.True(t, tracker.checkAndMark(event(pb.RecommendedAction_COMPONENT_RESET, "", false)))
	require.False(t, tracker.checkAndMark(event(pb.RecommendedAction_CUSTOM, "ACTION_A", false)))
	require.False(t, tracker.checkAndMark(event(pb.RecommendedAction_CUSTOM, "ACTION_B", false)))
	require.True(t, tracker.checkAndMark(event(pb.RecommendedAction_CUSTOM, "ACTION_B", false)))

	assert.True(t, tracker.clearUnhealthyCounterpart(event(pb.RecommendedAction_NONE, "", true)))
	assert.Zero(t, tracked(tracker))
}

func TestClearUnhealthyCounterpartNoopForUnhealthyEvent(t *testing.T) {
	now := time.Date(2026, 5, 14, 9, 0, 0, 0, time.UTC)
	tracker := newTracker(3*time.Minute, withNow(func() time.Time { return now }))
	event := &pb.HealthEvent{NodeName: "node-a", CheckName: "SysLogsXIDError"}

	tracker.checkAndMark(event)
	cleared := tracker.clearUnhealthyCounterpart(event)

	assert.False(t, cleared)
	assert.True(t, tracker.checkAndMark(event))
}

// TestCheckAndMark_SameIdempotencyKeyResend_NotDuplicate: the deployment platform
// connector stamps a per-event idempotency key and runs dedup before the
// write. A resend with the same key (the write failed, the client retried)
// keeps its first decision; a different batch with the same content is a
// duplicate; events without a key (the socket path) behave as before.
func TestCheckAndMark_SameIdempotencyKeyResend_NotDuplicate(t *testing.T) {
	tracker := newTracker(time.Minute)

	stamped := func(key string) *pb.HealthEvent {
		return &pb.HealthEvent{
			NodeName:  "node-a",
			CheckName: "SysLogsXIDError",
			ErrorCode: []string{"79"},
			Metadata:  map[string]string{datastore.HealthEventIdempotencyKeyMetadataField: key},
		}
	}

	require.False(t, tracker.checkAndMark(stamped("pod-1#k1#0")))
	assert.False(t, tracker.checkAndMark(stamped("pod-1#k1#0")), "the resend keeps its first decision")
	assert.True(t, tracker.checkAndMark(stamped("pod-1#k2#0")), "another batch with the same content is a duplicate")
	assert.False(t, tracker.checkAndMark(stamped("pod-1#k1#0")), "and the resend still is not")

	unstamped := newTracker(time.Minute)
	plain := &pb.HealthEvent{NodeName: "node-a", CheckName: "SysLogsXIDError", ErrorCode: []string{"79"}}
	require.False(t, unstamped.checkAndMark(plain))
	assert.True(t, unstamped.checkAndMark(plain), "without keys every repeat is a duplicate")
}

// TestCheckAndMark_CapacityReached_StaysBounded: the tracker never holds more than maxEntries keys;
// the key just marked always survives the eviction.
func TestCheckAndMark_CapacityReached_StaysBounded(t *testing.T) {
	tracker := newTracker(time.Hour, withMaxEntries(8))

	for i := range 50 {
		event := &pb.HealthEvent{NodeName: fmt.Sprintf("node-%d", i), CheckName: "SysLogsXIDError", ErrorCode: []string{"79"}}
		require.False(t, tracker.checkAndMark(event))
		assert.LessOrEqual(t, tracker.count, 8)
		assert.True(t, tracker.checkAndMark(event), "the key just marked is still remembered")
	}
}

// tracked sums the keys held in the per-check buckets.
func tracked(t *tracker) int {
	n := 0
	for _, bucket := range t.seen {
		n += len(bucket)
	}

	return n
}

// TestCheckAndMark_RecoveriesEvictionsExpiry_CountStaysInStep: the count that
// bounds the tracker equals the keys held in the buckets through marks,
// recoveries, evictions and expiry, and an emptied bucket is dropped.
func TestCheckAndMark_RecoveriesEvictionsExpiry_CountStaysInStep(t *testing.T) {
	now := time.Now()
	tr := newTracker(time.Minute, withMaxEntries(3))
	tr.now = func() time.Time { return now }

	unhealthy := func(node, check string) *pb.HealthEvent {
		return &pb.HealthEvent{NodeName: node, CheckName: check, IsHealthy: false, ErrorCode: []string{"79"}}
	}

	tr.checkAndMark(unhealthy("node-a", "xid"))
	tr.checkAndMark(unhealthy("node-b", "xid"))
	tr.checkAndMark(unhealthy("node-a", "sxid"))
	require.Equal(t, 3, tr.count)
	require.Equal(t, tr.count, tracked(tr))

	require.True(t, tr.clearUnhealthyCounterpart(&pb.HealthEvent{NodeName: "node-a", CheckName: "xid", IsHealthy: true}))
	require.Equal(t, 2, tr.count)
	require.Equal(t, tr.count, tracked(tr))
	require.Len(t, tr.seen, 2, "the emptied bucket of node-a/xid is dropped")
	require.False(t, tr.clearUnhealthyCounterpart(&pb.HealthEvent{NodeName: "node-a", CheckName: "xid", IsHealthy: true}),
		"nothing left to clear for that check")

	// Over capacity, one other entry goes from both maps.
	tr.checkAndMark(unhealthy("node-c", "xid"))
	tr.checkAndMark(unhealthy("node-d", "xid"))
	require.Equal(t, 3, tr.count)
	require.Equal(t, tr.count, tracked(tr))

	now = now.Add(2 * time.Minute)
	tr.evictExpired()
	require.Zero(t, tr.count)
	require.Empty(t, tr.seen)
}

// The rule of fault-quarantine (ADR-085): a recovery clears an entry when it
// names every entity of the entry that is not a detail entity, and, when it has
// error codes, when the entry has one of them.
func TestClearUnhealthyCounterpart_RecoveryNamesTheIdentity(t *testing.T) {
	gpu1 := []*pb.Entity{{EntityType: "PCI", EntityValue: "0000:01:00"}, {EntityType: "GPU_UUID", EntityValue: "GPU-1"}}
	xid13 := append(slices.Clone(gpu1), &pb.Entity{EntityType: "GPC", EntityValue: "0"})
	with := func(entities []*pb.Entity, extra ...*pb.Entity) []*pb.Entity {
		return append(slices.Clone(entities), extra...)
	}

	tests := []struct {
		name          string
		faultCodes    []string
		faultEntities []*pb.Entity
		detail        string
		recCodes      []string
		recEntities   []*pb.Entity
		cleared       bool
	}{
		{name: "same entities", faultCodes: []string{"154"}, faultEntities: gpu1, recEntities: gpu1, cleared: true},
		{name: "extra entities", faultCodes: []string{"154"}, faultEntities: gpu1,
			recEntities: with(gpu1, &pb.Entity{EntityType: "SM", EntityValue: "3"}), cleared: true},
		{name: "another GPU", faultCodes: []string{"154"}, faultEntities: gpu1,
			recEntities: []*pb.Entity{
				{EntityType: "PCI", EntityValue: "0000:02:00"}, {EntityType: "GPU_UUID", EntityValue: "GPU-2"},
			}},
		{name: "fewer entities", faultCodes: []string{"154"}, faultEntities: gpu1, recEntities: gpu1[:1]},
		{name: "detail entity left out", faultCodes: []string{"13"}, faultEntities: xid13, detail: "GPC",
			recEntities: gpu1, cleared: true},
		{name: "other detail entity", faultCodes: []string{"13"}, faultEntities: xid13, detail: "GPC",
			recEntities: with(gpu1, &pb.Entity{EntityType: "GPC", EntityValue: "7"}), cleared: true},
		{name: "not a detail entity", faultCodes: []string{"13"}, faultEntities: xid13, recEntities: gpu1},
		{name: "one of the codes", faultCodes: []string{"48", "63"}, faultEntities: gpu1,
			recCodes: []string{"63", "94"}, recEntities: gpu1, cleared: true},
		{name: "none of the codes", faultCodes: []string{"48"}, faultEntities: gpu1,
			recCodes: []string{"63"}, recEntities: gpu1},
		{name: "recovery with codes, fault without", faultEntities: gpu1, recCodes: []string{"63"}, recEntities: gpu1},
		{name: "no entities, same code", faultCodes: []string{"154"}, faultEntities: gpu1,
			recCodes: []string{"154"}, cleared: true},
		{name: "no entities, no codes", faultCodes: []string{"154"}, faultEntities: gpu1, cleared: true},
		{name: "fault without entities", faultCodes: []string{"154"}, recEntities: gpu1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tr := newTracker(time.Minute)
			fault := &pb.HealthEvent{
				NodeName:         "node-a",
				CheckName:        "SysLogsXIDError",
				ErrorCode:        tt.faultCodes,
				EntitiesImpacted: tt.faultEntities,
			}
			if tt.detail != "" {
				fault.Metadata = map[string]string{model.MetadataDetailEntities: tt.detail}
			}

			require.False(t, tr.checkAndMark(fault))

			cleared := tr.clearUnhealthyCounterpart(&pb.HealthEvent{
				NodeName:         "node-a",
				CheckName:        "SysLogsXIDError",
				IsHealthy:        true,
				ErrorCode:        tt.recCodes,
				EntitiesImpacted: tt.recEntities,
			})
			assert.Equal(t, tt.cleared, cleared)
			assert.Equal(t, !tt.cleared, tr.checkAndMark(fault), "a repeat is suppressed only while the entry is kept")
		})
	}
}

func TestDecodeEntitiesReadsWhatEncodeWrote(t *testing.T) {
	entities := []*pb.Entity{{EntityType: "PCI", EntityValue: "0000:01:00;x"}, {EntityType: "a:b", EntityValue: ""}}
	decoded := decodeEntities(encodeEntities(canonicalEntities(entities)))
	require.Len(t, decoded, 2)

	for i := range entities {
		assert.Equal(t, entities[i].GetEntityType(), decoded[i].GetEntityType())
		assert.Equal(t, entities[i].GetEntityValue(), decoded[i].GetEntityValue())
	}
}
