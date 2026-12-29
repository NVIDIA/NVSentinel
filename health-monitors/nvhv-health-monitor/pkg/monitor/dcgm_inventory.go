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
	"cmp"
	"log/slog"
	"maps"
	"slices"

	"github.com/nvidia/nvsentinel/health-monitors/nvhv-health-monitor/pkg/statefile"
)

// dcgmInventory remembers which GPU was in which slot, to find the GPUs that
// were replaced, mostly while the monitor was down. No later result names such a GPU, so
// its faults clear once the GPU that is there now reports.
type dcgmInventory struct {
	gpus     map[string]string // GPU UUID -> PCI address, "" if unknown
	replaced map[string]string // UUID of a replaced GPU -> PCI address where the new GPU is
}

func inventoryFromState(s statefile.State) dcgmInventory {
	inv := dcgmInventory{gpus: map[string]string{}, replaced: s.DCGMReplacedGPUs}

	// v1.37.0 saved no inventory, but it saved the slot of each GPU with a collection failure.
	for uuid, outage := range s.DCGMGPUCollection {
		if _, replaced := s.DCGMReplacedGPUs[uuid]; outage.PCI != "" && !replaced {
			inv.gpus[uuid] = outage.PCI
		}
	}

	maps.Copy(inv.gpus, s.DCGMInventory)

	return inv
}

// restoreWatchFaults loads the open faults of the last run. The first complete
// result of a check then clears those that are gone, with the entities they were
// sent with, also when the GPU moved.
func (t *dcgmTracker) restoreWatchFaults(saved map[string][]statefile.WatchFault) {
	for uuid, faults := range saved {
		for _, f := range faults {
			wk := dcgmWatchKey{gpuUUID: uuid, checkName: f.CheckName}
			if t.watches[wk] == nil {
				t.watches[wk] = &dcgmWatchState{active: map[string]dcgmActiveFault{}}
			}

			active := t.watches[wk].active
			active[f.ErrorCode] = dcgmActiveFault{
				code: f.ErrorCode, publishedPCI: append(active[f.ErrorCode].publishedPCI, f.PCI), restored: true,
			}
		}
	}
}

// openWatchFaults returns the open faults to save. Faults without a UUID are
// left out, because no healthy event is sent for them.
func (t *dcgmTracker) openWatchFaults() map[string][]statefile.WatchFault {
	faults := map[string][]statefile.WatchFault{}

	for _, wk := range slices.SortedFunc(maps.Keys(t.watches), compareWatchKey) {
		if wk.gpuUUID == "" {
			continue
		}

		active := t.watches[wk].active
		for _, code := range slices.Sorted(maps.Keys(active)) {
			for _, pci := range active[code].publishedPCI {
				faults[wk.gpuUUID] = append(faults[wk.gpuUUID],
					statefile.WatchFault{CheckName: wk.checkName, ErrorCode: code, PCI: pci})
			}
		}
	}

	return faults
}

// planReplacedGPUs clears the watch faults of replaced GPUs. Each check waits for
// a complete result of the new GPU, so the node is not released before that GPU's
// own faults are known.
func (t *dcgmTracker) planReplacedGPUs(snap dcgmSnapshot, p *dcgmPlan) {
	// A GPU without a UUID can be one that looks missing.
	if !snap.missingUUID {
		t.findReplacedGPUs(snap.gpus, p)
	}

	for _, wk := range slices.SortedFunc(maps.Keys(t.watches), compareWatchKey) {
		slot, replaced := p.inventory.replaced[wk.gpuUUID]
		if !replaced || len(t.watches[wk].active) == 0 {
			continue
		}

		if !snap.watchComplete(dcgmWatchKey{gpuUUID: gpuInSlot(snap.gpus, slot), checkName: wk.checkName}) {
			continue
		}

		next := t.watches[wk].clone()
		t.appendWatchRecoveries(wk, collectClearedWatchFaults(wk, next, &dcgmWatchPoll{}, p), true, p)
		p.setWatch(wk, next)
	}
}

// findReplacedGPUs compares the saved inventory with the current GPUs and
// updates it:
//
//	Saved        Now                        Result
//	A in slot 1  A in any slot              nothing: its own results clear its faults
//	A in slot 1  no A, new GPU in slot 1    A was replaced: clear its faults
//	A in slot 1  no A, no new GPU there     A is missing: keep it and its faults
func (t *dcgmTracker) findReplacedGPUs(current map[string]string, p *dcgmPlan) {
	saved := p.inventory
	next := dcgmInventory{gpus: maps.Clone(current), replaced: maps.Clone(saved.replaced)}

	maps.DeleteFunc(next.replaced, func(uuid, _ string) bool {
		_, back := current[uuid]

		return back
	})

	for _, uuid := range slices.Sorted(maps.Keys(saved.gpus)) {
		slot := saved.gpus[uuid]

		if now, present := current[uuid]; present {
			next.gpus[uuid] = cmp.Or(now, slot)

			continue
		}

		successor := gpuInSlot(current, slot)
		if successor == "" || saved.gpus[successor] != "" { // none there, or a GPU from another slot
			next.gpus[uuid] = slot

			continue
		}

		slog.Info("GPU was replaced; clearing its faults once the new GPU reports",
			"node", t.nodeName, "gpu", uuid, "pci", slot, "newGPU", successor)

		if next.replaced == nil {
			next.replaced = map[string]string{}
		}

		next.replaced[uuid] = slot
	}

	if !maps.Equal(next.gpus, saved.gpus) || !maps.Equal(next.replaced, saved.replaced) {
		p.inventory = next
		p.stateChanged = true
	}
}

// replacedGPUsWithFaults returns the replaced GPUs that still have a fault to clear.
func (t *dcgmTracker) replacedGPUsWithFaults() map[string]string {
	open := map[string]string{}

	for uuid, slot := range t.inventory.replaced {
		if t.outages.collection[uuid].raised {
			open[uuid] = slot
		}
	}

	for wk, w := range t.watches {
		if slot, replaced := t.inventory.replaced[wk.gpuUUID]; replaced && len(w.active) > 0 {
			open[wk.gpuUUID] = slot
		}
	}

	return open
}

// gpuInSlot returns the UUID of the GPU at a PCI address, or "" when there is none.
func gpuInSlot(gpus map[string]string, pci string) string {
	for uuid, at := range gpus {
		if at == pci && pci != "" {
			return uuid
		}
	}

	return ""
}
