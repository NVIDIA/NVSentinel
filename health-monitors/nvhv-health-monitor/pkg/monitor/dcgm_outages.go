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
	since   time.Time
	raised  bool
	persist bool // keep an open actionable scope across checkpoints, even after a strategy change
	pci     string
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
			o.collection[uuid] = dcgmOutage{since: ep.since}
		}
	}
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
	if s.DCGMConnectivity {
		t.outages.connectivity = dcgmOutage{raised: true, persist: true}
		t.setGauge(connectivityGauge(1))
	}

	for uuid, saved := range s.DCGMGPUCollection {
		t.outages.collection[uuid] = dcgmOutage{raised: true, persist: true, pci: saved.PCI}
		t.setGauge(collectionGauge(uuid, 1))
	}
}

func (t *dcgmTracker) exportState(s *statefile.State) {
	s.DCGMConnectivity = t.outages.connectivity.persist

	for uuid, ep := range t.outages.collection {
		if !ep.persist {
			continue
		}

		if s.DCGMGPUCollection == nil {
			s.DCGMGPUCollection = map[string]statefile.GPUOutageState{}
		}

		s.DCGMGPUCollection[uuid] = statefile.GPUOutageState{PCI: ep.pci}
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

	p.outages.collection = maps.Clone(t.outages.collection)

	for _, uuid := range slices.Sorted(maps.Keys(snap.gpuFailures)) {
		t.planGPUOutageFailing(uuid, snap.gpuFailures[uuid], p)
	}

	if len(snap.sourceFailures) > 0 {
		return
	}

	for _, uuid := range slices.Sorted(maps.Keys(t.outages.collection)) {
		if _, failed := snap.gpuFailures[uuid]; failed || !snap.evaluatedGPUs[uuid] {
			continue
		}

		t.recoverCollection(uuid, p)
	}

	if snap.canRecoverNode(t.outages.collection) {
		t.recoverCollection("", p)
	}
}

func (t *dcgmTracker) planGPUOutageFailing(uuid, msg string, p *dcgmPlan) {
	ep := t.outages.collection[uuid]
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

func (t *dcgmTracker) recoverCollection(uuid string, p *dcgmPlan) {
	ep := t.outages.collection[uuid]
	delete(p.outages.collection, uuid)

	if !ep.raised {
		return
	}

	msg := "DCGM health collection recovered"
	if uuid != "" {
		msg += " for " + uuid
	}

	p.events = append(p.events, t.buildEvent(
		DCGMGPUCollectionCheckName, true, false, pb.RecommendedAction_NONE, nil, gpuEntities(ep.pci, uuid), msg,
	))
	p.gaugeUpdates = append(p.gaugeUpdates, collectionGauge(uuid, 0))
	p.stateChanged = p.stateChanged || ep.persist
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
		if uuid != "" && ep.raised && !s.evaluatedGPUs[uuid] {
			return false
		}
	}

	return true
}
