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

func pcieResult(sev verdict.Severity, uuid, pci string) verdict.Result {
	return dcgmResult("dcgm_health_pci_replay_rate", "pcie", sev, uuid, pci)
}

// recoveriesOf returns the "check uuid@pci" of every healthy watch event of a GPU
// after the first skip events. The PCI address is empty when the event has none.
func (h *dcgmHarness) recoveriesOf(uuid string, skip int) []string {
	var out []string

	for _, e := range h.events()[skip:] {
		n := len(e.EntitiesImpacted)
		if !e.IsHealthy || n == 0 || e.EntitiesImpacted[n-1].EntityValue != uuid {
			continue
		}

		pci := ""
		if n == 2 {
			pci = e.EntitiesImpacted[0].EntityValue
		}

		out = append(out, e.CheckName+" "+uuid+"@"+pci)
	}

	return out
}

func TestDCGMInventory_ReplacedGPURecoversAfterTheNewGPUReports(t *testing.T) {
	h := newDCGMHarness(t, nil)
	h.poll(memResult(verdict.Critical, "GPU-OLD", slot1), pcieResult(verdict.Critical, "GPU-OLD", slot1))
	require.Equal(t, map[string]string{"GPU-OLD": slot1}, h.saved.DCGMInventory)
	require.Len(t, h.saved.DCGMWatchFaults["GPU-OLD"], 2)

	// The new GPU is identified but still warming up, so nothing clears yet.
	h.restart()
	before := len(h.events())
	h.poll(memResult(verdict.Info, "GPU-NEW", slot1))
	assert.Empty(t, h.recoveriesOf("GPU-OLD", before))
	require.Equal(t, map[string]string{"GPU-NEW": slot1}, h.saved.DCGMInventory)
	require.Equal(t, map[string]string{"GPU-OLD": slot1}, h.saved.DCGMReplacedGPUs)
	require.Len(t, h.saved.DCGMWatchFaults["GPU-OLD"], 2)

	// The faults to clear survive a restart and a failed publish.
	h.restart()
	h.failing = true
	h.poll(memResult(verdict.Critical, "GPU-NEW", slot1))
	require.Len(t, h.saved.DCGMWatchFaults["GPU-OLD"], 2)

	h.failing = false
	h.poll(memResult(verdict.Critical, "GPU-NEW", slot1))

	last := h.batches[len(h.batches)-1]
	require.False(t, last[0].IsHealthy, "the new GPU's fault goes out before the old GPU's recovery")
	assert.Equal(t, gpuEntities(slot1, "GPU-NEW"), last[0].EntitiesImpacted)
	assert.Equal(t, []string{DCGMWatchMem + " GPU-OLD@" + slot1}, h.recoveriesOf("GPU-OLD", before))

	// A check that reports later releases its own recovery, once.
	pcie := pcieResult(verdict.Pass, "GPU-NEW", slot1)
	h.poll(memResult(verdict.Critical, "GPU-NEW", slot1), pcie)
	h.poll(memResult(verdict.Critical, "GPU-NEW", slot1), pcie)
	assert.Equal(t, []string{
		DCGMWatchMem + " GPU-OLD@" + slot1, DCGMWatchPcie + " GPU-OLD@" + slot1,
	}, h.recoveriesOf("GPU-OLD", before))
	assert.Empty(t, h.saved.DCGMReplacedGPUs)
	assert.Equal(t, memFaultOf("GPU-NEW", slot1), h.saved.DCGMWatchFaults, "only the new GPU's fault is open")
}

func TestDCGMInventory_Compare(t *testing.T) {
	stored := map[string]string{"GPU-A": slot1, "GPU-B": slot2}
	pass := func(uuid, pci string) verdict.Result { return memResult(verdict.Pass, uuid, pci) }

	for _, tc := range []struct {
		name      string
		replaced  map[string]string
		results   []verdict.Result
		recovered []string // of GPU-A, which has an open fault from slot 1
		inventory map[string]string
	}{
		{
			name:      "moved GPU recovers at its old slot",
			results:   []verdict.Result{pass("GPU-A", slot3), pass("GPU-B", slot2)},
			recovered: []string{DCGMWatchMem + " GPU-A@" + slot1, DCGMWatchMem + " GPU-A@" + slot3},
			inventory: map[string]string{"GPU-A": slot3, "GPU-B": slot2},
		},
		{
			name:      "replaced GPU recovers",
			results:   []verdict.Result{pass("GPU-C", slot1), pass("GPU-B", slot2)},
			recovered: []string{DCGMWatchMem + " GPU-A@" + slot1},
			inventory: map[string]string{"GPU-B": slot2, "GPU-C": slot1},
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
			name:      "a GPU without a PCI address does not hold back the others",
			results:   []verdict.Result{pass("GPU-C", slot1), pass("GPU-B", "")},
			recovered: []string{DCGMWatchMem + " GPU-A@" + slot1},
			inventory: map[string]string{"GPU-B": slot2, "GPU-C": slot1},
		},
		{
			name:      "waits until every GPU has a UUID",
			results:   []verdict.Result{pass("GPU-C", slot1), pass("GPU-B", slot2), pass("", slot3)},
			inventory: stored,
		},
		{
			name:      "a replaced GPU put back keeps its fault until it passes",
			replaced:  map[string]string{"GPU-A": slot1},
			results:   []verdict.Result{memResult(verdict.Critical, "GPU-A", slot1), pass("GPU-B", "")},
			inventory: stored,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newDCGMHarness(t, func(cfg *Config) {
				cfg.SavedState = statefile.State{
					DCGMInventory: stored, DCGMReplacedGPUs: tc.replaced, DCGMWatchFaults: memFaultOf("GPU-A", slot1),
				}
			})

			h.now = h.now.Add(15 * time.Second)
			h.poll(tc.results...)

			assert.Equal(t, tc.recovered, h.recoveriesOf("GPU-A", 0))
			assert.Equal(t, tc.inventory, h.saved.DCGMInventory)
		})
	}
}

// memFaultOf returns the saved memory fault of a GPU, sent with each PCI address.
func memFaultOf(uuid string, pcis ...string) map[string][]statefile.WatchFault {
	saved := map[string][]statefile.WatchFault{}
	for _, pci := range pcis {
		saved[uuid] = append(saved[uuid],
			statefile.WatchFault{CheckName: DCGMWatchMem, ErrorCode: "DCGM_FR_ROW_REMAP_FAILURE", PCI: pci})
	}

	return saved
}

// DCGM can report the new GPU, or the GPU with the fault, only some polls after a start.
func TestDCGMInventory_FindsGPUsThatReportLate(t *testing.T) {
	h := newDCGMHarness(t, nil)
	other := memResult(verdict.Pass, "GPU-B", slot2)

	h.poll(other)
	h.poll(memResult(verdict.Critical, "GPU-OLD", slot1), other)

	h.restart()
	h.poll(other)
	assert.Empty(t, h.recoveriesOf("GPU-OLD", 0), "GPU-OLD is missing")

	h.poll(memResult(verdict.Pass, "GPU-NEW", slot1), other)
	assert.Equal(t, []string{DCGMWatchMem + " GPU-OLD@" + slot1}, h.recoveriesOf("GPU-OLD", 0))
}

func TestDCGMInventory_SwappedGPUWaitsForItselfNotTheGPUInItsOldSlot(t *testing.T) {
	h := newDCGMHarness(t, func(cfg *Config) {
		cfg.SavedState = statefile.State{
			DCGMInventory: map[string]string{"GPU-A": slot1, "GPU-B": slot2}, DCGMWatchFaults: memFaultOf("GPU-A", slot1),
		}
	})
	gpuB := memResult(verdict.Pass, "GPU-B", slot1)

	h.poll(memResult(verdict.Info, "GPU-A", slot2), gpuB)
	assert.Empty(t, h.recoveriesOf("GPU-A", 0), "GPU-A is still warming up")

	h.poll(gpuB)
	assert.Empty(t, h.recoveriesOf("GPU-A", 0), "GPU-A is missing from the poll")

	h.poll(memResult(verdict.Critical, "GPU-A", slot2), gpuB)
	assert.Empty(t, h.recoveriesOf("GPU-A", 0), "GPU-A still has the fault")
	assert.Equal(t, memFaultOf("GPU-A", slot1, slot2), h.saved.DCGMWatchFaults)

	h.restart()
	h.poll(memResult(verdict.Pass, "GPU-A", slot2), gpuB)
	assert.Equal(t, []string{
		DCGMWatchMem + " GPU-A@" + slot1, DCGMWatchMem + " GPU-A@" + slot2,
	}, h.recoveriesOf("GPU-A", 0))
	assert.Empty(t, h.saved.DCGMWatchFaults)
}

// A fault sent before the PCI address was known names only the UUID, so its
// healthy event must name only the UUID too.
func TestDCGMWatchFaults_RecoverWithTheEntitiesTheyWereSentWith(t *testing.T) {
	for _, tc := range []struct {
		name      string
		after     verdict.Result
		recovered []string
	}{
		{
			"the GPU was replaced", memResult(verdict.Pass, "GPU-NEW", slot1),
			[]string{DCGMWatchMem + " GPU-OLD@"},
		},
		{
			"the fault cleared during a restart", memResult(verdict.Pass, "GPU-OLD", slot1),
			[]string{DCGMWatchMem + " GPU-OLD@", DCGMWatchMem + " GPU-OLD@" + slot1},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newDCGMHarness(t, nil)
			h.poll(memResult(verdict.Critical, "GPU-OLD", ""))
			h.poll(memResult(verdict.Critical, "GPU-OLD", slot1))
			require.Equal(t, memFaultOf("GPU-OLD", ""), h.saved.DCGMWatchFaults)

			h.restart()
			h.poll(tc.after)
			assert.Equal(t, tc.recovered, h.recoveriesOf("GPU-OLD", 0))
			assert.Empty(t, h.saved.DCGMWatchFaults)
		})
	}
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
	require.Contains(t, h.saved.DCGMGPUCollection, "GPU-OLD")
	require.Equal(t, map[string]string{"GPU-OLD": slot1}, h.saved.DCGMReplacedGPUs)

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

// The new GPU first fails to collect and names only its UUID. It is found as the
// replacement once a result names its slot.
func TestDCGMInventory_ReplacementFirstReportsWithoutItsPCIAddress(t *testing.T) {
	h := newDCGMHarness(t, nil)
	h.poll(memResult(verdict.Critical, "GPU-OLD", slot1))

	h.restart()
	h.poll(dcgmUnknownResult("dcgm_health_row_remap_failure", "gpu", []string{"GPU-NEW"}, "GPU is lost"))
	assert.Empty(t, h.recoveriesOf("GPU-OLD", 0), "the slot of the new GPU is not known yet")
	require.Equal(t, map[string]string{"GPU-OLD": slot1, "GPU-NEW": ""}, h.saved.DCGMInventory)

	h.poll(memResult(verdict.Pass, "GPU-NEW", slot1))
	assert.Equal(t, []string{DCGMWatchMem + " GPU-OLD@" + slot1}, h.recoveriesOf("GPU-OLD", 0))
	assert.Equal(t, map[string]string{"GPU-NEW": slot1}, h.saved.DCGMInventory)
	assert.Empty(t, h.saved.DCGMWatchFaults)
}
