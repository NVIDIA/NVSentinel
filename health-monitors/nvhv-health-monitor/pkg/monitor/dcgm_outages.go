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
	"time"

	pb "github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/health-monitors/nvhv-health-monitor/pkg/metrics"
	"github.com/nvidia/nvsentinel/health-monitors/nvhv-health-monitor/pkg/statefile"
)

const dcgmUnknownGPULabel = "unknown"

// Outage timers follow observations. Only publication commits raises and clears.
type dcgmOutages struct {
	connectivity  dcgmOutage
	connBaselined bool
	collection    map[string]dcgmOutage // empty UUID means node scope
}

type dcgmOutage struct {
	since      time.Time
	raised     bool
	persist    bool            // keep an open actionable scope across checkpoints, even after a strategy change
	pci        string          // of the fault event; the recovery must name the same entities
	replacedAt string          // slot where a new GPU replaced this one; empty if none did
	failedCats map[string]bool // in-memory categories that failed; empty (e.g. restored) holds on any source failure
}

// After a failed publish, keep timer starts and resets for unreported outages.
// A previously raised outage must remain raised until its recovery is delivered.
func (o *dcgmOutages) keepTimers(next dcgmOutages) {
	if !o.connectivity.raised {
		o.connectivity.since = next.connectivity.since
	}

	for uuid, ep := range o.collection {
		if _, active := next.collection[uuid]; !ep.raised && !active {
			delete(o.collection, uuid)
		}
	}

	for uuid, ep := range next.collection {
		if !o.collection[uuid].raised {
			o.collection[uuid] = dcgmOutage{since: ep.since, failedCats: maps.Clone(ep.failedCats)}
		}
	}
}

// markReplaced records that a new GPU took the slot of a GPU with a raised outage.
func (o *dcgmOutages) markReplaced(uuid, slot string) {
	ep := o.collection[uuid]
	if !ep.raised {
		return
	}

	ep.replacedAt = slot
	o.collection = maps.Clone(o.collection)
	o.collection[uuid] = ep
}

func (t *dcgmTracker) raiseIfDue(ep *dcgmOutage) bool {
	if ep.raised {
		return false
	}

	now := t.now()
	if ep.since.IsZero() {
		ep.since = now
	}

	if now.Sub(ep.since) < t.collectionFailureAfter {
		return false
	}

	ep.raised = true
	ep.persist = t.strategy == pb.ProcessingStrategy_EXECUTE_REMEDIATION

	return true
}

func (t *dcgmTracker) applySavedState(s statefile.State) {
	t.inventory = inventoryFromState(s)

	if s.DCGMConnectivity {
		t.outages.connectivity = dcgmOutage{raised: true, persist: true}
		t.setGauge(connectivityGauge(1))
	}

	for uuid, saved := range s.DCGMGPUCollection {
		t.outages.collection[uuid] = dcgmOutage{
			raised:     true,
			persist:    true,
			pci:        saved.PCI,
			replacedAt: saved.ReplacedAt,
			failedCats: map[string]bool{"": true},
		}
		t.setGauge(collectionGauge(uuid, 1))
	}
}

func (t *dcgmTracker) exportState(s *statefile.State) {
	s.DCGMConnectivity = t.outages.connectivity.persist
	s.DCGMInventory = t.inventory.gpus
	s.DCGMHeldRecoveries = t.inventory.held

	for uuid, ep := range t.outages.collection {
		if !ep.persist {
			continue
		}

		if s.DCGMGPUCollection == nil {
			s.DCGMGPUCollection = map[string]statefile.GPUOutageState{}
		}

		s.DCGMGPUCollection[uuid] = statefile.GPUOutageState{PCI: ep.pci, ReplacedAt: ep.replacedAt}
	}
}

func connectivityGauge(value float64) dcgmGaugeUpdate {
	return dcgmGaugeUpdate{
		checkName: DCGMConnectivityCheckName, errorCode: DCGMConnectivityErrorCode, isFatal: true, value: value,
	}
}

func collectionGauge(uuid string, value float64) dcgmGaugeUpdate {
	if uuid == "" {
		uuid = dcgmUnknownGPULabel
	}

	return dcgmGaugeUpdate{
		checkName: DCGMGPUCollectionCheckName, gpuUUID: uuid, errorCode: DCGMGPUCollectionErrorCode,
		isFatal: true, value: value,
	}
}

func (t *dcgmTracker) recordCollectionErrorMetrics(snap dcgmSnapshot) {
	if snap.suppressedIMEX {
		metrics.DCGMSuppressedIncidents.WithLabelValues(t.nodeName, dcgmIMEXUnhealthyCode).Inc()
	}

	for uuid, msg := range snap.gpuFailures {
		if uuid != "" {
			slog.Warn("DCGM health collection failed for GPU", "node", t.nodeName, "gpu", uuid, "detail", msg)
			metrics.DCGMGPUCollectionErrors.WithLabelValues(t.nodeName, uuid).Inc()
		}
	}

	hasSourceFailure := len(snap.sourceFailures) > 0
	if hasSourceFailure || snap.missingUUID {
		slog.Warn("DCGM health snapshot is incomplete; holding recoveries",
			"node", t.nodeName, "unownedError", hasSourceFailure,
			"missingUUID", snap.missingUUID, "sourceError", snap.sourceFailureMsg, "gpuError", snap.gpuFailures[""])
		metrics.DCGMGPUCollectionErrors.WithLabelValues(t.nodeName, dcgmUnknownGPULabel).Inc()
	}
}

func (t *dcgmTracker) planConnectivityOutage(msg string, p *dcgmPlan) {
	if !t.raiseIfDue(&p.outages.connectivity) {
		return
	}

	msg = cmp.Or(msg, "DCGM health checks did not return any evaluated results")

	p.events = append(p.events, t.buildEvent(
		DCGMConnectivityCheckName, false, true, pb.RecommendedAction_CONTACT_SUPPORT,
		[]string{DCGMConnectivityErrorCode}, nil, msg,
	))
	p.gaugeUpdates = append(p.gaugeUpdates, connectivityGauge(1))
	p.stateChanged = p.outages.connectivity.persist
}

func (t *dcgmTracker) planConnectivityHealthy(p *dcgmPlan) {
	ep := p.outages.connectivity
	p.outages.connectivity = dcgmOutage{}

	if !ep.raised && p.outages.connBaselined {
		return
	}

	if ep.raised {
		p.gaugeUpdates = append(p.gaugeUpdates, connectivityGauge(0))
		p.stateChanged = p.stateChanged || ep.persist
	}

	p.events = append(p.events, t.buildEvent(
		DCGMConnectivityCheckName, true, false, pb.RecommendedAction_NONE,
		nil, nil, "DCGM connectivity reported no errors",
	))
	p.outages.connBaselined = true
}

func hasRaisedCollectionOutage(collection map[string]dcgmOutage) bool {
	for _, ep := range collection {
		if ep.raised {
			return true
		}
	}

	return false
}

func (t *dcgmTracker) planGPUOutages(snap dcgmSnapshot, p *dcgmPlan) {
	if len(snap.gpuFailures) == 0 && len(t.outages.collection) == 0 {
		return
	}

	p.outages.collection = maps.Clone(p.outages.collection)

	for _, uuid := range slices.Sorted(maps.Keys(snap.gpuFailures)) {
		t.planGPUOutageFailing(uuid, snap.gpuFailures[uuid], snap.gpuFailureCats[uuid], p)
	}

	for _, uuid := range slices.Sorted(maps.Keys(t.outages.collection)) {
		if uuid != "" {
			t.planGPUOutageRecovery(uuid, snap, p)
		}
	}

	t.planNodeOutageRecovery(snap, p)
}

func (t *dcgmTracker) planGPUOutageRecovery(uuid string, snap dcgmSnapshot, p *dcgmPlan) {
	if _, failed := snap.gpuFailures[uuid]; failed {
		return
	}

	ep := p.outages.collection[uuid]
	if snap.sourceFailureBlocks(ep.failedCats) {
		return
	}

	if snap.evaluatedGPUs[uuid] {
		t.recoverCollection(uuid, "", p)
	} else if ep.replacedAt != "" && snap.slotCollects(ep.replacedAt) {
		t.recoverCollection(uuid,
			"DCGM health collection recovered for "+uuid+" (GPU replaced at PCI "+ep.replacedAt+")", p)
	}
}

func (t *dcgmTracker) planNodeOutageRecovery(snap dcgmSnapshot, p *dcgmPlan) {
	node, active := p.outages.collection[""]
	if !active || snap.sourceFailureBlocks(node.failedCats) {
		return
	}

	if snap.canRecoverNode(p.outages.collection) {
		t.recoverCollection("", "", p)
	}
}

func (t *dcgmTracker) planGPUOutageFailing(uuid, msg string, cats map[string]bool, p *dcgmPlan) {
	ep := t.outages.collection[uuid]
	ep.failedCats = mergeCategories(ep.failedCats, cats)

	if !t.raiseIfDue(&ep) {
		p.outages.collection[uuid] = ep

		return
	}

	msg = cmp.Or(msg, "DCGM could not collect GPU health")

	ep.pci = t.gpuPCI[uuid]
	p.outages.collection[uuid] = ep
	p.events = append(p.events, t.buildEvent(
		DCGMGPUCollectionCheckName, false, true, pb.RecommendedAction_CONTACT_SUPPORT,
		[]string{DCGMGPUCollectionErrorCode}, gpuEntities(ep.pci, uuid), msg,
	))
	p.gaugeUpdates = append(p.gaugeUpdates, collectionGauge(uuid, 1))
	p.stateChanged = p.stateChanged || ep.persist
}

func mergeCategories(existing, added map[string]bool) map[string]bool {
	if len(added) == 0 {
		return existing
	}

	merged := maps.Clone(existing)
	if merged == nil {
		merged = make(map[string]bool, len(added))
	}

	maps.Copy(merged, added)

	return merged
}

func (t *dcgmTracker) recoverCollection(uuid, customMsg string, p *dcgmPlan) {
	ep := t.outages.collection[uuid]
	delete(p.outages.collection, uuid)

	if !ep.raised {
		return
	}

	msg := customMsg
	if msg == "" {
		msg = "DCGM health collection recovered"
		if uuid != "" {
			msg += " for " + uuid
		}
	}

	p.events = append(p.events, t.buildEvent(
		DCGMGPUCollectionCheckName, true, false, pb.RecommendedAction_NONE, nil, gpuEntities(ep.pci, uuid), msg,
	))
	p.gaugeUpdates = append(p.gaugeUpdates, collectionGauge(uuid, 0))
	p.stateChanged = p.stateChanged || ep.persist
}

func (s dcgmSnapshot) sourceFailureBlocks(failedCats map[string]bool) bool {
	if len(s.sourceFailures) == 0 {
		return false
	}

	if len(failedCats) == 0 {
		return true
	}

	for cat := range failedCats {
		if cat == "" || s.hasSourceFailureFor(cat) {
			return true
		}
	}

	return false
}

// slotCollects reports whether DCGM could read the health of the GPU at pci.
func (s dcgmSnapshot) slotCollects(pci string) bool {
	uuid := s.evaluatedPCI[pci]
	_, failed := s.gpuFailures[uuid]

	return uuid != "" && !failed
}

// A recovery without entities clears the entire check. One poll must cover
// every GPU with a raised collection failure, including those restored at startup.
func (s dcgmSnapshot) canRecoverNode(collection map[string]dcgmOutage) bool {
	node, active := collection[""]
	if !active || s.missingUUID {
		return false
	}

	// An interrupted timer resets without publishing a recovery.
	if !node.raised {
		return true
	}

	if len(s.gpuFailures) != 0 || len(s.evaluatedGPUs) == 0 {
		return false
	}

	for uuid, ep := range collection {
		if uuid != "" && ep.raised {
			return false
		}
	}

	return true
}
