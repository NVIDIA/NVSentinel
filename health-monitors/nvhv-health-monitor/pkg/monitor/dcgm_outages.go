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
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strconv"
	"time"

	pb "github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/health-monitors/nvhv-health-monitor/pkg/metrics"
	"github.com/nvidia/nvsentinel/health-monitors/nvhv-health-monitor/pkg/statefile"
)

const dcgmUnknownGPULabel = "unknown"

type dcgmGPUOutage struct {
	since    time.Time
	raised   bool
	pci      string
	strategy pb.ProcessingStrategy
}

type dcgmConnCommit struct {
	failingSince time.Time
	raised       bool
	strategy     pb.ProcessingStrategy
	baselined    bool
}

type dcgmGPUOutageCommit struct {
	episode *dcgmGPUOutage // nil means remove episode
}

func (t *dcgmTracker) applySavedState(s statefile.State) {
	now := t.now()

	if s.DCGMConnectivity != nil {
		strategy := parseSavedStrategy(s.DCGMConnectivity.Strategy, t.strategy)
		t.connFailingSince = now
		t.connRaised = true
		t.connStrategy = strategy
		t.setOutageGauge(DCGMConnectivityCheckName, "", DCGMConnectivityErrorCode, strategy, 1)
	}

	for gpuUUID, saved := range s.DCGMGPUCollection {
		strategy := parseSavedStrategy(saved.Strategy, t.strategy)
		t.gpuFailing[gpuUUID] = &dcgmGPUOutage{
			since:    now,
			raised:   true,
			pci:      saved.PCI,
			strategy: strategy,
		}
		t.setOutageGauge(DCGMGPUCollectionCheckName, gpuUUID, DCGMGPUCollectionErrorCode, strategy, 1)
	}
}

func (t *dcgmTracker) exportState(s *statefile.State) {
	if t.connRaised {
		s.DCGMConnectivity = &statefile.OutageState{Strategy: t.connStrategy.String()}
	} else {
		s.DCGMConnectivity = nil
	}

	if len(t.gpuFailing) == 0 {
		s.DCGMGPUCollection = nil

		return
	}

	raised := map[string]statefile.GPUOutageState{}

	for gpuUUID, ep := range t.gpuFailing {
		if ep.raised {
			raised[gpuUUID] = statefile.GPUOutageState{
				PCI:      ep.pci,
				Strategy: ep.strategy.String(),
			}
		}
	}

	if len(raised) == 0 {
		s.DCGMGPUCollection = nil

		return
	}

	s.DCGMGPUCollection = raised
}

func parseSavedStrategy(raw string, fallback pb.ProcessingStrategy) pb.ProcessingStrategy {
	if v, ok := pb.ProcessingStrategy_value[raw]; ok && pb.ProcessingStrategy(v) != pb.ProcessingStrategy_UNSPECIFIED {
		return pb.ProcessingStrategy(v)
	}

	return fallback
}

func (t *dcgmTracker) setOutageGauge(
	checkName, gpuUUID, errorCode string, strategy pb.ProcessingStrategy, val float64,
) {
	metrics.DCGMActiveFaults.WithLabelValues(
		t.nodeName, checkName, gpuUUID, errorCode, strconv.FormatBool(true), strategy.String(),
	).Set(val)
}

func (t *dcgmTracker) recordCollectionErrorMetrics(snap dcgmSnapshot) {
	for _, gpuUUID := range slices.Sorted(maps.Keys(snap.perGPUUnknown)) {
		slog.Warn("DCGM health collection failed for GPU",
			"node", t.nodeName, "gpu", gpuUUID, "detail", snap.perGPUUnknown[gpuUUID].message)
		metrics.DCGMGPUCollectionErrors.WithLabelValues(t.nodeName, gpuUUID).Inc()
	}

	for _, gpuUUID := range slices.Sorted(maps.Keys(snap.truncatedGPUs)) {
		slog.Warn("DCGM health report was truncated at incident limit; holding recoveries",
			"node", t.nodeName, "gpu", gpuUUID)

		if _, counted := snap.perGPUUnknown[gpuUUID]; !counted {
			metrics.DCGMGPUCollectionErrors.WithLabelValues(t.nodeName, gpuUUID).Inc()
		}
	}

	if snap.hasSourceFailure || snap.hasMissingUUIDOrOther {
		slog.Warn("DCGM health snapshot is incomplete; holding recoveries",
			"node", t.nodeName, "unownedError", snap.hasSourceFailure,
			"missingUUIDOrOther", snap.hasMissingUUIDOrOther, "detail", snap.sourceFailureMsg)
		metrics.DCGMGPUCollectionErrors.WithLabelValues(t.nodeName, dcgmUnknownGPULabel).Inc()
	}
}

func (t *dcgmTracker) planConnectivityOutage(snap dcgmSnapshot, p *dcgmPlan) {
	now := t.now()
	since := t.connFailingSince

	if since.IsZero() {
		since = now
	}

	promote := t.connRaised &&
		t.connStrategy == pb.ProcessingStrategy_STORE_ONLY &&
		t.strategy == pb.ProcessingStrategy_EXECUTE_REMEDIATION

	if (!t.connRaised && now.Sub(since) >= t.collectionFailureAfter) || promote {
		msg := snap.sourceFailureMsg
		if msg == "" {
			msg = "DCGM health checks did not return any evaluated results"
		}

		if promote {
			p.gaugeUpdates = append(p.gaugeUpdates, dcgmGaugeUpdate{
				checkName: DCGMConnectivityCheckName, gpuUUID: "", errorCode: DCGMConnectivityErrorCode,
				isFatal: true, strategy: t.connStrategy, value: 0,
			})
		}

		p.events = append(p.events, t.buildEvent(
			DCGMConnectivityCheckName, false, true, pb.RecommendedAction_CONTACT_SUPPORT,
			[]string{DCGMConnectivityErrorCode}, nil, msg, t.strategy,
		))
		p.gaugeUpdates = append(p.gaugeUpdates, dcgmGaugeUpdate{
			checkName: DCGMConnectivityCheckName, gpuUUID: "", errorCode: DCGMConnectivityErrorCode,
			isFatal: true, strategy: t.strategy, value: 1,
		})
		p.connCommit = &dcgmConnCommit{
			failingSince: since,
			raised:       true,
			strategy:     t.strategy,
			baselined:    true,
		}
		p.stateChanged = true

		return
	}

	if t.connFailingSince.IsZero() {
		p.connCommit = &dcgmConnCommit{
			failingSince: since,
			raised:       t.connRaised,
			strategy:     t.connStrategy,
			baselined:    t.connBaselined,
		}
	}
}

func (t *dcgmTracker) planConnectivityHealthy(p *dcgmPlan) {
	if !t.connRaised && t.connBaselined && t.connFailingSince.IsZero() {
		return
	}

	if !t.connRaised && t.connBaselined {
		p.connCommit = &dcgmConnCommit{baselined: true}

		return
	}

	recoveryStrategy := t.strategy
	if t.connRaised {
		recoveryStrategy = t.connStrategy
		p.gaugeUpdates = append(p.gaugeUpdates, dcgmGaugeUpdate{
			checkName: DCGMConnectivityCheckName, gpuUUID: "", errorCode: DCGMConnectivityErrorCode,
			isFatal: true, strategy: t.connStrategy, value: 0,
		})
		p.stateChanged = true
	}

	p.events = append(p.events, t.buildEvent(
		DCGMConnectivityCheckName, true, false, pb.RecommendedAction_NONE,
		nil, nil, "DCGM connectivity reported no errors", recoveryStrategy,
	))

	// When a saved STORE_ONLY outage clears on the first poll after cutover to
	// EXECUTE_REMEDIATION, also emit an EXECUTE_REMEDIATION healthy baseline so
	// k8s_connector creates NVHVDcgmConnectivityFailure=False.
	if t.needsCutoverConnectivityBaseline() {
		p.events = append(p.events, t.buildEvent(
			DCGMConnectivityCheckName, true, false, pb.RecommendedAction_NONE,
			nil, nil, "DCGM connectivity reported no errors", t.strategy,
		))
	}

	p.connCommit = &dcgmConnCommit{baselined: true}
}

func (t *dcgmTracker) needsCutoverConnectivityBaseline() bool {
	return t.connRaised &&
		!t.connBaselined &&
		t.connStrategy == pb.ProcessingStrategy_STORE_ONLY &&
		t.strategy == pb.ProcessingStrategy_EXECUTE_REMEDIATION
}

func (t *dcgmTracker) planGPUOutages(snap dcgmSnapshot, incompleteGlobal bool, p *dcgmPlan) {
	now := t.now()

	for _, gpuUUID := range slices.Sorted(maps.Keys(snap.perGPUUnknown)) {
		t.planGPUOutageFailing(gpuUUID, snap.perGPUUnknown[gpuUUID], now, p)
	}

	for _, gpuUUID := range slices.Sorted(maps.Keys(t.gpuFailing)) {
		if _, stillFailing := snap.perGPUUnknown[gpuUUID]; stillFailing {
			continue
		}

		t.planGPUOutageRecovery(gpuUUID, snap, incompleteGlobal, p)
	}
}

func (t *dcgmTracker) planGPUOutageFailing(
	gpuUUID string, info dcgmGPUUnknownInfo, now time.Time, p *dcgmPlan,
) {
	prev := t.gpuFailing[gpuUUID]
	since := now
	raised := false
	prevStrategy := t.strategy
	prevPCI := ""

	if prev != nil {
		since = prev.since
		raised = prev.raised
		prevStrategy = prev.strategy
		prevPCI = prev.pci
	}

	pci := t.resolveGPUOutagePCI(gpuUUID, info.pci, prevPCI)
	promote := raised &&
		prevStrategy == pb.ProcessingStrategy_STORE_ONLY &&
		t.strategy == pb.ProcessingStrategy_EXECUTE_REMEDIATION

	if (!raised && now.Sub(since) >= t.collectionFailureAfter) || promote {
		msg := info.message
		if msg == "" {
			msg = fmt.Sprintf("DCGM health collection failed for %s", gpuUUID)
		}

		if promote {
			p.gaugeUpdates = append(p.gaugeUpdates, dcgmGaugeUpdate{
				checkName: DCGMGPUCollectionCheckName, gpuUUID: gpuUUID, errorCode: DCGMGPUCollectionErrorCode,
				isFatal: true, strategy: prevStrategy, value: 0,
			})
		}

		p.events = append(p.events, t.buildEvent(
			DCGMGPUCollectionCheckName, false, true, pb.RecommendedAction_CONTACT_SUPPORT,
			[]string{DCGMGPUCollectionErrorCode}, dcgmEntities(pci, gpuUUID), msg, t.strategy,
		))
		p.gaugeUpdates = append(p.gaugeUpdates, dcgmGaugeUpdate{
			checkName: DCGMGPUCollectionCheckName, gpuUUID: gpuUUID, errorCode: DCGMGPUCollectionErrorCode,
			isFatal: true, strategy: t.strategy, value: 1,
		})
		t.stageGPUOutageCommit(p, gpuUUID, &dcgmGPUOutage{
			since:    since,
			raised:   true,
			pci:      pci,
			strategy: t.strategy,
		})
		p.stateChanged = true

		return
	}

	if prev == nil {
		t.stageGPUOutageCommit(p, gpuUUID, &dcgmGPUOutage{
			since:    since,
			raised:   false,
			pci:      pci,
			strategy: t.strategy,
		})
	}
}

func (t *dcgmTracker) planGPUOutageRecovery(
	gpuUUID string, snap dcgmSnapshot, incompleteGlobal bool, p *dcgmPlan,
) {
	ep := t.gpuFailing[gpuUUID]
	if !snap.evaluatedGPUs[gpuUUID] || snap.truncatedGPUs[gpuUUID] || incompleteGlobal {
		return
	}

	if !ep.raised {
		t.stageGPUOutageCommit(p, gpuUUID, nil)

		return
	}

	p.events = append(p.events, t.buildEvent(
		DCGMGPUCollectionCheckName, true, false, pb.RecommendedAction_NONE,
		nil, dcgmEntities(ep.pci, gpuUUID),
		fmt.Sprintf("DCGM health collection recovered for %s", gpuUUID), ep.strategy,
	))
	p.gaugeUpdates = append(p.gaugeUpdates, dcgmGaugeUpdate{
		checkName: DCGMGPUCollectionCheckName, gpuUUID: gpuUUID, errorCode: DCGMGPUCollectionErrorCode,
		isFatal: true, strategy: ep.strategy, value: 0,
	})
	t.stageGPUOutageCommit(p, gpuUUID, nil)
	p.stateChanged = true
}

func (t *dcgmTracker) resolveGPUOutagePCI(gpuUUID, msgPCI, prevPCI string) string {
	if pci := t.gpuPCI[gpuUUID]; pci != "" {
		return pci
	}

	if msgPCI != "" {
		return msgPCI
	}

	return prevPCI
}

func (t *dcgmTracker) stageGPUOutageCommit(p *dcgmPlan, gpuUUID string, ep *dcgmGPUOutage) {
	if p.gpuOutageCommits == nil {
		p.gpuOutageCommits = map[string]*dcgmGPUOutageCommit{}
	}

	p.gpuOutageCommits[gpuUUID] = &dcgmGPUOutageCommit{episode: ep}
}

func (t *dcgmTracker) commitOutages(p dcgmPlan) {
	if p.connCommit != nil {
		t.connFailingSince = p.connCommit.failingSince
		t.connRaised = p.connCommit.raised
		t.connStrategy = p.connCommit.strategy
		t.connBaselined = p.connCommit.baselined
	}

	for gpuUUID, c := range p.gpuOutageCommits {
		if c.episode == nil {
			delete(t.gpuFailing, gpuUUID)

			continue
		}

		t.gpuFailing[gpuUUID] = c.episode
	}
}
