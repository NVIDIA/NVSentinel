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
	"log/slog"
	"maps"
	"slices"

	pb "github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/health-monitors/nvhv-health-monitor/pkg/statefile"
)

// dcgmWatchChecks are the checks whose old faults are cleared when a GPU moves or is replaced.
var dcgmWatchChecks = []string{
	DCGMWatchAll, DCGMWatchDriver, DCGMWatchInforom, DCGMWatchMem,
	DCGMWatchNvlink, DCGMWatchPcie, DCGMWatchPower, DCGMWatchThermal,
}

// dcgmInventory remembers which GPU was in which slot, to find the GPUs that
// moved or were replaced while the monitor was down. Their old faults name a
// UUID and PCI address that no later result has, so nothing else clears them.
type dcgmInventory struct {
	gpus map[string]string // GPU UUID -> PCI address
	// held are the healthy events for those old faults that are not sent yet.
	// Each waits for a full result of its check on the GPU that is there now, so
	// the node is not released before that GPU's own faults are known.
	held     []statefile.HeldRecovery
	compared bool // the saved inventory was compared since this start
}

func inventoryFromState(s statefile.State) dcgmInventory {
	inv := dcgmInventory{gpus: map[string]string{}, held: s.DCGMHeldRecoveries}

	// v1.37.0 saved no inventory, but it saved the slot of each GPU with a collection failure.
	for uuid, outage := range s.DCGMGPUCollection {
		if outage.PCI != "" && outage.ReplacedAt == "" {
			inv.gpus[uuid] = outage.PCI
		}
	}

	maps.Copy(inv.gpus, s.DCGMInventory)

	return inv
}

// planOldFaultRecoveries clears the old faults of moved and replaced GPUs. It
// looks for such GPUs once per start, then sends each healthy event when ready.
func (t *dcgmTracker) planOldFaultRecoveries(snap dcgmSnapshot, p *dcgmPlan) {
	if !p.inventory.compared {
		if !snap.identifiesEveryGPU() {
			return
		}

		t.findMovedAndReplacedGPUs(snap.gpus, p)
	}

	var held []statefile.HeldRecovery

	for _, h := range p.inventory.held {
		// A moved GPU is still in the inventory and waits for its own result. A
		// replaced one is not, and waits for the GPU now in its slot.
		waitFor := h.GPUUUID
		if _, known := p.inventory.gpus[waitFor]; !known {
			waitFor = gpuInSlot(snap.gpus, h.PCI)
		}

		if !snap.watchComplete(dcgmWatchKey{gpuUUID: waitFor, checkName: h.CheckName}) {
			held = append(held, h)

			continue
		}

		p.events = append(p.events, t.buildEvent(
			h.CheckName, true, false, pb.RecommendedAction_NONE, nil, gpuEntities(h.PCI, h.GPUUUID),
			"GPU moved or was replaced; "+h.CheckName+" faults cleared",
		))
		p.stateChanged = true
	}

	p.inventory.held = held
}

// findMovedAndReplacedGPUs compares the saved inventory with the current GPUs
// and saves the current GPUs:
//
//	Saved        Now                        Result
//	A in slot 1  A in slot 1                nothing
//	A in slot 1  A in another slot          A moved: clear its faults in slot 1
//	A in slot 1  no A, new GPU in slot 1    A was replaced: clear its faults
//	A in slot 1  no A, no new GPU there     A is missing: keep it and its faults
func (t *dcgmTracker) findMovedAndReplacedGPUs(current map[string]string, p *dcgmPlan) {
	saved := p.inventory.gpus
	next := dcgmInventory{gpus: maps.Clone(current), compared: true}

	// A GPU put back in its old slot has the same entities again, so the held
	// event would clear its current faults. Its own results clear the old ones.
	for _, h := range p.inventory.held {
		if current[h.GPUUUID] != h.PCI {
			next.held = append(next.held, h)
		}
	}

	for _, uuid := range slices.Sorted(maps.Keys(saved)) {
		oldPCI := saved[uuid]

		newPCI, present := current[uuid]
		if newPCI == oldPCI {
			continue
		}

		if !present {
			successor := gpuInSlot(current, oldPCI)
			if _, known := saved[successor]; successor == "" || known {
				next.gpus[uuid] = oldPCI

				continue
			}

			p.outages.markReplaced(uuid, oldPCI)
		}

		slog.Info("GPU moved or was replaced; clearing its old faults",
			"node", t.nodeName, "gpu", uuid, "oldPCI", oldPCI, "newPCI", newPCI)

		for _, check := range dcgmWatchChecks {
			next.held = append(next.held, statefile.HeldRecovery{CheckName: check, GPUUUID: uuid, PCI: oldPCI})
		}
	}

	p.inventory = next
	p.stateChanged = true
}

// identifiesEveryGPU reports whether each GPU in the poll has a UUID and a PCI address.
func (s dcgmSnapshot) identifiesEveryGPU() bool {
	// A GPU in slot "" has no known address.
	return len(s.gpus) > 0 && !s.missingUUID && gpuInSlot(s.gpus, "") == ""
}

// gpuInSlot returns the UUID of the GPU at a PCI address, or "" when there is none.
func gpuInSlot(gpus map[string]string, pci string) string {
	for uuid, at := range gpus {
		if at == pci {
			return uuid
		}
	}

	return ""
}
