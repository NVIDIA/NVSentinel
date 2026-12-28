// Copyright (c) 2026, NVIDIA CORPORATION.  All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package monitor

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	pb "github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/health-monitors/nvhv-health-monitor/pkg/statefile"
	"github.com/nvidia/nvsentinel/health-monitors/nvhv-health-monitor/pkg/verdict"
)

const (
	slot1 = "0000:1a:00.0"
	slot2 = "0000:1b:00.0"
	slot3 = "0000:1c:00.0"
)

func memResult(sev verdict.Severity, uuid, pci string) verdict.Result {
	return dcgmResult("dcgm_health_row_remap_failure", "gpu", sev, uuid, pci)
}

// recoveriesOf returns the "check uuid@pci" of every healthy event of a GPU
// after the first skip events.
func (h *dcgmHarness) recoveriesOf(uuid string, skip int) []string {
	var out []string

	for _, e := range h.events()[skip:] {
		if n := len(e.EntitiesImpacted); e.IsHealthy && n == 2 && e.EntitiesImpacted[1].EntityValue == uuid {
			out = append(out, e.CheckName+" "+uuid+"@"+e.EntitiesImpacted[0].EntityValue)
		}
	}

	return out
}

func TestDCGMInventory_ReplacedGPURecoversAfterTheNewGPUReports(t *testing.T) {
	h := newDCGMHarness(t, nil)
	h.poll(memResult(verdict.Critical, "GPU-OLD", slot1))
	require.Equal(t, map[string]string{"GPU-OLD": slot1}, h.saved.DCGMInventory)

	// The new GPU is identified but still warming up, so nothing clears yet.
	h.restart()
	before := len(h.events())
	h.poll(memResult(verdict.Info, "GPU-NEW", slot1))
	assert.Empty(t, h.recoveriesOf("GPU-OLD", before))
	require.Equal(t, map[string]string{"GPU-NEW": slot1}, h.saved.DCGMInventory)
	require.Len(t, h.saved.DCGMHeldRecoveries, len(dcgmWatchChecks))

	// The held recoveries survive a restart and a failed publish.
	h.restart()
	h.failing = true
	h.poll(memResult(verdict.Critical, "GPU-NEW", slot1))
	require.Len(t, h.saved.DCGMHeldRecoveries, len(dcgmWatchChecks))

	h.failing = false
	h.poll(memResult(verdict.Critical, "GPU-NEW", slot1))

	last := h.batches[len(h.batches)-1]
	require.False(t, last[0].IsHealthy, "the new GPU's fault goes out before the old GPU's recovery")
	assert.Equal(t, gpuEntities(slot1, "GPU-NEW"), last[0].EntitiesImpacted)
	assert.Equal(t, []string{DCGMWatchMem + " GPU-OLD@" + slot1}, h.recoveriesOf("GPU-OLD", before))
	assert.Len(t, h.saved.DCGMHeldRecoveries, len(dcgmWatchChecks)-1, "checks with no result stay held")

	// A check that reports later releases its own recovery, once.
	pcie := dcgmResult("dcgm_health_pci_replay_rate", "pcie", verdict.Pass, "GPU-NEW", slot1)
	h.poll(memResult(verdict.Critical, "GPU-NEW", slot1), pcie)
	h.poll(memResult(verdict.Critical, "GPU-NEW", slot1), pcie)
	assert.Equal(t, []string{
		DCGMWatchMem + " GPU-OLD@" + slot1, DCGMWatchPcie + " GPU-OLD@" + slot1,
	}, h.recoveriesOf("GPU-OLD", before))
}

func TestDCGMInventory_Compare(t *testing.T) {
	stored := map[string]string{"GPU-A": slot1, "GPU-B": slot2}
	pass := func(uuid, pci string) verdict.Result { return memResult(verdict.Pass, uuid, pci) }

	for _, tc := range []struct {
		name      string
		held      []statefile.HeldRecovery
		results   []verdict.Result
		recovered []string // of GPU-A, besides its own baseline
		inventory map[string]string
	}{
		{
			name:      "moved GPU recovers at its old slot",
			results:   []verdict.Result{pass("GPU-A", slot3), pass("GPU-B", slot2)},
			recovered: []string{DCGMWatchMem + " GPU-A@" + slot1},
			inventory: map[string]string{"GPU-A": slot3, "GPU-B": slot2},
		},
		{
			name:      "missing GPU keeps its faults",
			results:   []verdict.Result{pass("GPU-B", slot2), pass("GPU-C", slot3)},
			inventory: map[string]string{"GPU-A": slot1, "GPU-B": slot2, "GPU-C": slot3},
		},
		{
			name:      "a known GPU that moves into the slot is not a replacement",
			results:   []verdict.Result{pass("GPU-B", slot1)},
			inventory: map[string]string{"GPU-A": slot1, "GPU-B": slot1},
		},
		{
			name:      "waits until every GPU has a PCI address",
			results:   []verdict.Result{pass("GPU-C", slot1), pass("GPU-B", "")},
			inventory: stored,
		},
		{
			name:      "waits until every GPU has a UUID",
			results:   []verdict.Result{pass("GPU-C", slot1), pass("GPU-B", slot2), pass("", slot3)},
			inventory: stored,
		},
		{
			name:      "a GPU put back in its slot drops its held recovery",
			held:      []statefile.HeldRecovery{{CheckName: DCGMWatchMem, GPUUUID: "GPU-A", PCI: slot1}},
			results:   []verdict.Result{memResult(verdict.Critical, "GPU-A", slot1), pass("GPU-B", slot2)},
			inventory: stored,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newDCGMHarness(t, func(cfg *Config) {
				cfg.SavedState = statefile.State{DCGMInventory: stored, DCGMHeldRecoveries: tc.held}
			})

			h.now = h.now.Add(15 * time.Second)
			h.poll(tc.results...)

			var recovered []string
			for _, r := range h.recoveriesOf("GPU-A", 0) {
				if r != DCGMWatchMem+" GPU-A@"+slot3 {
					recovered = append(recovered, r)
				}
			}

			assert.Equal(t, tc.recovered, recovered)
			assert.Equal(t, tc.inventory, h.saved.DCGMInventory)
		})
	}
}

func TestDCGMInventory_SwappedGPUWaitsForItselfNotTheGPUInItsOldSlot(t *testing.T) {
	h := newDCGMHarness(t, func(cfg *Config) {
		cfg.SavedState = statefile.State{DCGMInventory: map[string]string{"GPU-A": slot1, "GPU-B": slot2}}
	})
	gpuB := memResult(verdict.Pass, "GPU-B", slot1)

	h.poll(memResult(verdict.Info, "GPU-A", slot2), gpuB)
	assert.Empty(t, h.recoveriesOf("GPU-A", 0), "GPU-A is still warming up")

	h.poll(gpuB)
	assert.Empty(t, h.recoveriesOf("GPU-A", 0), "GPU-A is missing from the poll")

	h.poll(memResult(verdict.Critical, "GPU-A", slot2), gpuB)
	assert.Equal(t, []string{DCGMWatchMem + " GPU-A@" + slot1}, h.recoveriesOf("GPU-A", 0))
}

// The outage was raised before any result named the GPU's PCI address. Its
// recovery must name the same entities, although the inventory has the address.
func TestDCGMInventory_ReplacedGPUCollectionOutageRecoversWithItsPublishedEntities(t *testing.T) {
	h := newDCGMHarness(t, nil)
	lost := dcgmUnknownResult("dcgm_health_pci_replay_rate", "pcie", []string{"GPU-OLD"}, "GPU is lost")

	h.poll(lost)
	h.now = h.now.Add(5 * time.Minute)
	h.poll(lost)
	h.poll(lost, memResult(verdict.Pass, "GPU-OLD", slot1))
	require.Equal(t, statefile.GPUOutageState{}, h.saved.DCGMGPUCollection["GPU-OLD"])

	// The replacement is found while the new GPU fails to collect, and kept over a restart.
	newLost := dcgmUnknownResult("dcgm_health_pci_replay_rate", "pcie", []string{"GPU-NEW"}, "GPU is lost")

	h.restart()
	h.poll(newLost, memResult(verdict.Pass, "GPU-NEW", slot1))
	require.Equal(t, statefile.GPUOutageState{ReplacedAt: slot1}, h.saved.DCGMGPUCollection["GPU-OLD"])

	h.restart()
	h.poll(memResult(verdict.Pass, "GPU-NEW", slot1))
	assert.Empty(t, h.saved.DCGMGPUCollection)

	var recoveries []*pb.HealthEvent

	for _, e := range h.events() {
		if e.CheckName == DCGMGPUCollectionCheckName && e.IsHealthy {
			recoveries = append(recoveries, e)
		}
	}

	require.Len(t, recoveries, 1)
	assert.Equal(t, gpuEntities("", "GPU-OLD"), recoveries[0].EntitiesImpacted)
}
