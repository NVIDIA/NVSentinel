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
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	pb "github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/health-monitors/nvhv-health-monitor/pkg/metrics"
	"github.com/nvidia/nvsentinel/health-monitors/nvhv-health-monitor/pkg/verdict"
)

type dcgmWatchKey struct {
	gpuUUID     string
	pciFallback string // set only when gpuUUID == "" to separate unnamed GPUs
	checkName   string
}

type dcgmActiveFault struct {
	code     string
	severity dcgmSeverity
	isFatal  bool
	action   pb.RecommendedAction
	// The watch key fixes the UUID. Keep each PCI used for this code, including "" for UUID-only reports.
	publishedPCI []string
	// restored is set on a fault from the state file until a poll reports it again.
	restored bool
}

type dcgmWatchState struct {
	baselined bool
	active    map[string]dcgmActiveFault
}

func (s *dcgmWatchState) clone() *dcgmWatchState {
	if s == nil {
		return &dcgmWatchState{active: map[string]dcgmActiveFault{}}
	}

	return &dcgmWatchState{
		baselined: s.baselined,
		active:    maps.Clone(s.active),
	}
}

type dcgmObservedFault struct {
	code     string
	severity dcgmSeverity
	isFatal  bool
	action   pb.RecommendedAction
	message  string
}

type dcgmWatchPoll struct {
	pci         string
	incomplete  bool
	faults      map[string]dcgmObservedFault
	passedCodes map[string]bool
}

type dcgmGaugeUpdate struct {
	checkName string
	gpuUUID   string
	errorCode string
	isFatal   bool
	value     float64
}

type dcgmPlan struct {
	events       []*pb.HealthEvent
	watchUpdates map[dcgmWatchKey]*dcgmWatchState
	outages      dcgmOutages
	inventory    dcgmInventory
	gaugeUpdates []dcgmGaugeUpdate
	stateChanged bool
}

type dcgmTracker struct {
	agent                  string
	nodeName               string
	strategy               pb.ProcessingStrategy
	collectionFailureAfter time.Duration
	now                    func() time.Time
	chassisSerial          func() string
	policy                 *DCGMPolicy

	watches map[dcgmWatchKey]*dcgmWatchState
	gpuPCI  map[string]string
	outages dcgmOutages

	inventory dcgmInventory

	archSkipLogged     bool
	disabledSkipLogged bool
}

func newDCGMTracker(cfg Config) *dcgmTracker {
	policy := cfg.DCGM.Policy
	if policy == nil {
		policy = &DCGMPolicy{}
	}

	t := &dcgmTracker{
		agent:                  cfg.Agent,
		nodeName:               cfg.NodeName,
		strategy:               cmp.Or(cfg.DCGM.ProcessingStrategy, cfg.ProcessingStrategy),
		collectionFailureAfter: cfg.CollectionFailureAfter,
		now:                    cfg.Now,
		chassisSerial:          cfg.DCGM.ChassisSerial,
		policy:                 policy,
		watches:                map[dcgmWatchKey]*dcgmWatchState{},
		gpuPCI:                 map[string]string{},
		outages:                dcgmOutages{collection: map[string]dcgmOutage{}},
	}

	t.applySavedState(cfg.SavedState)

	return t
}

// dcgmSnapshot is the classified DCGM portion of a single NVHV verdict.
type dcgmSnapshot struct {
	dcgmBusy             bool
	dcgmResultCount      int
	archSkippedCount     int
	disabledSkippedCount int
	otherSkippedCount    int
	sourceFailures       map[string]string // keyed by lowercase NVHV category; "" blocks all categories
	sourceFailureMsg     string
	suppressedIMEX       bool
	missingUUID          bool
	responded            bool              // any non-UNKNOWN dcgm_health_* result (including INFO or unnamed)
	identifiedResponse   bool              // any non-UNKNOWN dcgm_health_* result carrying a GPU UUID
	gpus                 map[string]string // every GPU UUID in the poll -> PCI address, "" if unknown
	evaluatedGPUs        map[string]bool
	evaluatedPCI         map[string]string // normalized PCI -> evaluated GPU UUID
	gpuFailures          map[string]string // first UNKNOWN per UUID; "" is the node-level scope
	gpuFailureCats       map[string]map[string]bool
	watchPolls           map[dcgmWatchKey]*dcgmWatchPoll
}

func (t *dcgmTracker) plan(v *verdict.Verdict) dcgmPlan {
	snap := t.classify(v)
	p := dcgmPlan{outages: t.outages, inventory: t.inventory}

	if t.handleSkippedOnly(snap) {
		return p
	}

	if snap.wholeDCGMOutage() {
		t.planConnectivityOutage(snap.sourceFailureMsg, &p)

		return p
	}

	t.recordCollectionErrorMetrics(snap)
	t.planWatches(snap, &p)
	t.planReplacedGPUs(snap, &p)
	t.planGPUOutages(snap, &p)

	if snap.identifiedResponse ||
		(len(snap.gpuFailures) > 0 &&
			(!p.outages.connectivity.raised || hasRaisedCollectionOutage(p.outages.collection))) {
		t.planConnectivityHealthy(&p)
	}

	return p
}

func (t *dcgmTracker) handleSkippedOnly(snap dcgmSnapshot) bool {
	if snap.onlyUnsupportedArchitecture() {
		if !t.archSkipLogged {
			slog.Warn("All DCGM health checks were skipped due to unsupported GPU architecture",
				"node", t.nodeName, "skipped", snap.archSkippedCount)
			t.archSkipLogged = true
		}

		t.disabledSkipLogged = false

		return true
	}

	t.archSkipLogged = false

	if snap.onlyDisabledChecks() {
		if !t.disabledSkipLogged {
			slog.Warn("All applicable DCGM health checks are disabled in NVHV configuration",
				"node", t.nodeName, "disabled", snap.disabledSkippedCount, "archSkipped", snap.archSkippedCount)
			t.disabledSkipLogged = true
		}

		return true
	}

	t.disabledSkipLogged = false

	return false
}

func (s dcgmSnapshot) wholeDCGMOutage() bool {
	if s.dcgmBusy || (!s.responded && len(s.gpuFailures) == 0) {
		return true
	}

	// Established-session DCGM timeouts return a dcgm_health source error
	// alongside unnamed provisional GPU UNKNOWN entries and no evaluated results.
	_, hasUnnamed := s.gpuFailures[""]

	return len(s.sourceFailures) > 0 && !s.responded && len(s.gpuFailures) == 1 && hasUnnamed
}

func (s dcgmSnapshot) hasSourceFailureFor(category string) bool {
	if _, all := s.sourceFailures[""]; all {
		return true
	}

	_, catFailed := s.sourceFailures[category]

	return catFailed
}

func (s dcgmSnapshot) hasGPUFailureFor(uuid, category string) bool {
	cats := s.gpuFailureCats[uuid]

	return cats[""] || cats[category]
}

func (s dcgmSnapshot) onlyUnsupportedArchitecture() bool {
	return !s.dcgmBusy && s.dcgmResultCount == 0 &&
		s.archSkippedCount > 0 && s.disabledSkippedCount == 0 && s.otherSkippedCount == 0
}

func (s dcgmSnapshot) onlyDisabledChecks() bool {
	return !s.dcgmBusy && s.dcgmResultCount == 0 &&
		s.disabledSkippedCount > 0 && s.otherSkippedCount == 0
}

func (t *dcgmTracker) classify(v *verdict.Verdict) dcgmSnapshot {
	snap := dcgmSnapshot{
		sourceFailures: map[string]string{},
		gpus:           map[string]string{},
		evaluatedGPUs:  map[string]bool{},
		evaluatedPCI:   map[string]string{},
		gpuFailures:    map[string]string{},
		gpuFailureCats: map[string]map[string]bool{},
		watchPolls:     map[dcgmWatchKey]*dcgmWatchPoll{},
	}

	for _, r := range v.Skipped {
		recordSkippedDCGMCheck(r, &snap)
	}

	for _, r := range v.Results {
		if isDCGMBusyResult(r) {
			snap.dcgmBusy = true
			if snap.sourceFailureMsg == "" {
				snap.sourceFailureMsg = strings.Join(r.Messages, "; ")
			}

			continue
		}

		if !isDCGMHealthCheck(r.CheckID) {
			continue
		}

		if r.Skipped {
			recordSkippedDCGMCheck(r, &snap)

			continue
		}

		snap.dcgmResultCount++
		t.classifyResult(r, &snap)
	}

	return snap
}

func recordSkippedDCGMCheck(r verdict.Result, snap *dcgmSnapshot) {
	if !isDCGMHealthCheck(r.CheckID) {
		return
	}

	switch r.SkipReason {
	case verdict.SkipReasonArchUnsupported:
		snap.archSkippedCount++
	case verdict.SkipReasonCheckDisabled:
		snap.disabledSkippedCount++
	default:
		snap.otherSkippedCount++
	}
}

func (t *dcgmTracker) classifyResult(r verdict.Result, snap *dcgmSnapshot) {
	gpuUUID := extractDCGMGPUUUID(r)
	pci := normalizeDCGMPCI(r.ObservedStrings[dcgmObservedPCIAddress])

	if gpuUUID != "" {
		if pci != "" {
			t.gpuPCI[gpuUUID] = pci
		}

		snap.gpus[gpuUUID] = t.gpuPCI[gpuUUID]
	}

	if r.Severity == verdict.Unknown || isCollectionFailure(r) {
		snap.recordCollectionFailure(r, gpuUUID)

		return
	}

	snap.responded = true

	stem := strings.TrimSuffix(strings.TrimPrefix(r.CheckID, dcgmCheckPrefix), dcgmSharedFabricSuffix)
	wk := dcgmWatchKey{gpuUUID: gpuUUID, checkName: dcgmWatch(stem, r.Category)}

	if gpuUUID == "" {
		snap.missingUUID = true

		// Hold baselines and recoveries for unnamed GPUs, but still publish
		// observed faults with COMPONENT_RESET falling back to RESTART_VM.
		if r.Severity != verdict.Critical && r.Severity != verdict.Warning {
			return
		}

		wk.pciFallback = pci
	} else {
		snap.identifiedResponse = true
	}

	wp := ensureWatchPoll(snap, wk, pci)

	if t.classifyEvaluatedResult(r, stem, gpuUUID, wp) {
		recordEvaluatedGPU(snap, gpuUUID, pci)
	}
}

func recordEvaluatedGPU(snap *dcgmSnapshot, gpuUUID, pci string) {
	if gpuUUID == "" {
		return
	}

	snap.evaluatedGPUs[gpuUUID] = true
	if pci != "" {
		snap.evaluatedPCI[pci] = gpuUUID
	}
}

func ensureWatchPoll(snap *dcgmSnapshot, wk dcgmWatchKey, pci string) *dcgmWatchPoll {
	wp := snap.watchPolls[wk]
	if wp == nil {
		wp = &dcgmWatchPoll{
			faults:      map[string]dcgmObservedFault{},
			passedCodes: map[string]bool{},
		}
		snap.watchPolls[wk] = wp
	}

	if pci != "" {
		wp.pci = pci
	}

	return wp
}

func (snap *dcgmSnapshot) recordCollectionFailure(r verdict.Result, gpuUUID string) {
	msg := strings.Join(r.Messages, "; ")
	cat := strings.ToLower(strings.TrimSpace(r.Category))

	if slices.Contains(r.AffectedEntities, dcgmSourceEntity) {
		if isLegacyIMEXSourceFailure(r.Category, r.Messages) {
			snap.suppressedIMEX = true

			return
		}

		if _, exists := snap.sourceFailures[cat]; !exists {
			snap.sourceFailures[cat] = msg
		}

		if snap.sourceFailureMsg == "" {
			snap.sourceFailureMsg = msg
		}

		return
	}

	if gpuUUID == "" {
		snap.missingUUID = true
	}

	if _, exists := snap.gpuFailures[gpuUUID]; !exists {
		snap.gpuFailures[gpuUUID] = msg
	}

	if snap.gpuFailureCats[gpuUUID] == nil {
		snap.gpuFailureCats[gpuUUID] = map[string]bool{}
	}

	snap.gpuFailureCats[gpuUUID][cat] = true
}

// isLegacyIMEXSourceFailure reports whether a dcgm_health source failure in
// the nvlink category carries only legacy (pre-DCGM 4.7) non-GPU IMEX faults.
// On idle DRA nodes DCGM < 4.7 reports DCGM_FR_IMEX_UNHEALTHY on DCGM_FE_NONE
// under DCGM_HEALTH_WATCH_NVLINK, which NVHV surfaces as an unowned nvlink
// source failure. Matches gpu-health-monitor's default imexMonitoringEnabled:
// false filtering and fails closed if any other clause is present.
func isLegacyIMEXSourceFailure(category string, messages []string) bool {
	if strings.ToLower(strings.TrimSpace(category)) != dcgmCategoryNVLink || len(messages) == 0 {
		return false
	}

	for _, raw := range messages {
		_, rest, ok := strings.Cut(raw, dcgmIncompletePrefix)
		if !ok || rest == "" {
			return false
		}

		for clause := range strings.SplitSeq(rest, "; ") {
			if !strings.HasPrefix(clause, dcgmNVLinkNonGPUIMEXPrefix) {
				return false
			}
		}
	}

	return true
}

func (t *dcgmTracker) classifyEvaluatedResult(r verdict.Result, stem, gpuUUID string, wp *dcgmWatchPoll) bool {
	switch r.Severity {
	case verdict.Pass:
		if !strings.HasPrefix(stem, "unknown_") {
			wp.passedCodes[canonicalDCGMCode("DCGM_FR_"+stem)] = true
		}

		return true
	case verdict.Warning, verdict.Critical:
		if strings.HasPrefix(stem, "unknown_") {
			return t.classifyCatchAll(r, gpuUUID, wp)
		}

		sev, action := dcgmSeverityWarn, pb.RecommendedAction_NONE
		if r.Severity == verdict.Critical {
			sev, action = dcgmSeverityFail, recommendedAction(r)
		}

		code := canonicalDCGMCode("DCGM_FR_" + stem)
		t.addCode(code, sev, action, gpuUUID, strings.Join(r.Messages, "; "), wp)

		return true
	case verdict.Info, verdict.Unknown:
	}

	wp.incomplete = true

	return false
}

func (t *dcgmTracker) addCode(
	code string,
	sev dcgmSeverity,
	action pb.RecommendedAction,
	gpuUUID string,
	msg string,
	wp *dcgmWatchPoll,
) {
	key := dcgmCodeSeverityKey{code: code, severity: sev}
	if t.policy.suppressed[key] || t.policy.suppressed[dcgmCodeSeverityKey{code: code}] {
		metrics.DCGMSuppressedIncidents.WithLabelValues(t.nodeName, code).Inc()
		wp.passedCodes[code] = true

		return
	}

	if override, ok := t.policy.actionOverrides[key]; ok {
		action = override
	}

	if action == pb.RecommendedAction_COMPONENT_RESET && gpuUUID == "" {
		action = pb.RecommendedAction_RESTART_VM
	}

	recordObservedFault(wp, dcgmObservedFault{
		code:     code,
		severity: sev,
		isFatal:  action != pb.RecommendedAction_NONE,
		action:   action,
		message:  msg,
	})
}

func (t *dcgmTracker) classifyCatchAll(r verdict.Result, gpuUUID string, wp *dcgmWatchPoll) bool {
	rawCodes := r.DCGMUnknownCodes
	if len(rawCodes) == 0 {
		slog.Warn("DCGM catch-all check reported WARNING without dcgm_unknown_codes; holding recovery",
			"node", t.nodeName, "check", r.CheckID, "gpu", gpuUUID)

		wp.incomplete = true

		return false
	}

	msg := strings.Join(r.Messages, "; ")

	for _, num := range slices.Sorted(maps.Keys(rawCodes)) {
		rawRes := rawCodes[num]
		if rawRes < int64(dcgmSeverityWarn) {
			continue
		}

		sev := dcgmSeverityWarn
		if rawRes >= int64(dcgmSeverityFail) {
			sev = dcgmSeverityFail
		}

		// NVHV recommends monitoring both severities and sends numeric DCGM codes.
		t.addCode(strconv.FormatInt(num, 10), sev, pb.RecommendedAction_NONE, gpuUUID, msg, wp)
	}

	return true
}

func recordObservedFault(wp *dcgmWatchPoll, obs dcgmObservedFault) {
	if prev, ok := wp.faults[obs.code]; ok && prev.severity > obs.severity {
		return
	}

	wp.faults[obs.code] = obs
}

func (t *dcgmTracker) planWatches(snap dcgmSnapshot, p *dcgmPlan) {
	keys := slices.SortedFunc(maps.Keys(snap.watchPolls), compareWatchKey)

	for _, wk := range keys {
		t.reconcileWatch(wk, snap.watchPolls[wk], snap.watchComplete(wk), p)
	}
}

// watchComplete reports whether the poll has the full state of a watch on a GPU.
func (s dcgmSnapshot) watchComplete(wk dcgmWatchKey) bool {
	wp := s.watchPolls[wk]
	if wp == nil || wp.incomplete || s.missingUUID {
		return false
	}

	cat := dcgmWatchCategory(wk.checkName)

	return !s.hasSourceFailureFor(cat) && !s.hasGPUFailureFor(wk.gpuUUID, cat)
}

func (t *dcgmTracker) reconcileWatch(
	wk dcgmWatchKey, wp *dcgmWatchPoll, complete bool, p *dcgmPlan,
) {
	next := t.watches[wk].clone()
	pci := cmp.Or(wp.pci, t.gpuPCI[wk.gpuUUID])

	changed := false

	for _, code := range slices.Sorted(maps.Keys(wp.faults)) {
		obs := wp.faults[code]
		if t.applyObservedFault(wk, next, obs, pci, p) {
			changed = true
		}
	}

	if complete && t.applyWatchRecoveryOrBaseline(wk, next, wp, pci, p) {
		changed = true
	}

	if changed {
		p.setWatch(wk, next)
	}
}

func (p *dcgmPlan) setWatch(wk dcgmWatchKey, next *dcgmWatchState) {
	if p.watchUpdates == nil {
		p.watchUpdates = map[dcgmWatchKey]*dcgmWatchState{}
	}

	p.watchUpdates[wk] = next
	p.stateChanged = true
}

func (t *dcgmTracker) applyObservedFault(
	wk dcgmWatchKey, next *dcgmWatchState, obs dcgmObservedFault, pci string, p *dcgmPlan,
) bool {
	prevFault, exists := next.active[obs.code]
	// A restored fault is published again, so that the connector can record it.
	if exists && !prevFault.restored {
		// A reported WARN cannot downgrade a fatal FAIL. Suppressed incidents count as absent.
		if prevFault.isFatal && prevFault.severity == dcgmSeverityFail && obs.severity == dcgmSeverityWarn {
			return false
		}

		// Re-publish only when severity escalates or action/fatality changes.
		escalated := obs.severity > prevFault.severity ||
			obs.isFatal != prevFault.isFatal ||
			obs.action != prevFault.action
		if !escalated {
			return false
		}

		p.gaugeUpdates = append(p.gaugeUpdates, dcgmGaugeUpdate{
			checkName: wk.checkName, gpuUUID: wk.gpuUUID, errorCode: prevFault.code,
			isFatal: prevFault.isFatal, value: 0,
		})
	}

	publishedPCI := prevFault.publishedPCI
	if !slices.Contains(publishedPCI, pci) {
		publishedPCI = append(slices.Clone(publishedPCI), pci)
	}

	next.active[obs.code] = dcgmActiveFault{
		code:         obs.code,
		severity:     obs.severity,
		isFatal:      obs.isFatal,
		action:       obs.action,
		publishedPCI: publishedPCI,
	}

	p.events = append(p.events, t.buildEvent(
		wk.checkName, false, obs.isFatal, obs.action, []string{obs.code}, gpuEntities(pci, wk.gpuUUID), obs.message,
	))
	p.gaugeUpdates = append(p.gaugeUpdates, dcgmGaugeUpdate{
		checkName: wk.checkName, gpuUUID: wk.gpuUUID, errorCode: obs.code,
		isFatal: obs.isFatal, value: 1,
	})

	return true
}

func (t *dcgmTracker) applyWatchRecoveryOrBaseline(
	wk dcgmWatchKey, next *dcgmWatchState, wp *dcgmWatchPoll, pci string, p *dcgmPlan,
) bool {
	wasBaselined := next.baselined
	next.baselined = true

	cleared := collectClearedWatchFaults(wk, next, wp, p)

	if !wasBaselined {
		if !hasFatalActiveFault(next.active) {
			t.appendBaselineOrFullRecovery(wk, cleared, pci, p)

			return true
		}

		t.appendWatchRecoveries(wk, cleared, false, p)
		t.appendInitialPassedCodes(wk, next, wp, cleared, pci, p)

		return true
	}

	if len(cleared) == 0 {
		return false
	}

	t.appendWatchRecoveries(wk, cleared, len(next.active) == 0, p)

	return true
}

func hasFatalActiveFault(active map[string]dcgmActiveFault) bool {
	for _, f := range active {
		if f.isFatal {
			return true
		}
	}

	return false
}

func (t *dcgmTracker) appendBaselineOrFullRecovery(
	wk dcgmWatchKey, cleared []dcgmActiveFault, pci string, p *dcgmPlan,
) {
	if len(cleared) > 0 {
		t.appendWatchRecoveries(wk, cleared, true, p)

		for _, cf := range cleared {
			if slices.Contains(cf.publishedPCI, pci) {
				return
			}
		}
	}

	p.events = append(p.events, t.buildEvent(
		wk.checkName, true, false, pb.RecommendedAction_NONE, nil, gpuEntities(pci, wk.gpuUUID),
		fmt.Sprintf("%s reported no errors", wk.checkName),
	))
}

// On the first complete poll after startup when a fatal fault is active on the
// watch, emit per-code healthy events for each passing dedicated check so any
// sibling code that cleared while the monitor was down clears right away.
func (t *dcgmTracker) appendInitialPassedCodes(
	wk dcgmWatchKey, next *dcgmWatchState, wp *dcgmWatchPoll, cleared []dcgmActiveFault, pci string, p *dcgmPlan,
) {
	alreadyCleared := make(map[string]bool, len(cleared))
	for _, cf := range cleared {
		alreadyCleared[cf.code] = true
	}

	for _, code := range slices.Sorted(maps.Keys(wp.passedCodes)) {
		if alreadyCleared[code] {
			continue
		}

		if _, active := next.active[code]; active {
			continue
		}

		p.events = append(p.events, t.buildEvent(
			wk.checkName, true, false, pb.RecommendedAction_NONE, []string{code}, gpuEntities(pci, wk.gpuUUID),
			fmt.Sprintf("%s no longer reports %s", wk.checkName, code),
		))
	}
}

func collectClearedWatchFaults(
	wk dcgmWatchKey, next *dcgmWatchState, wp *dcgmWatchPoll, p *dcgmPlan,
) []dcgmActiveFault {
	var cleared []dcgmActiveFault

	for _, code := range slices.Sorted(maps.Keys(next.active)) {
		if _, stillActive := wp.faults[code]; stillActive {
			continue
		}

		cf := next.active[code]
		cleared = append(cleared, cf)

		delete(next.active, code)

		// The gauge of a restored fault was not set since the start.
		if cf.restored {
			continue
		}

		p.gaugeUpdates = append(p.gaugeUpdates, dcgmGaugeUpdate{
			checkName: wk.checkName, gpuUUID: wk.gpuUUID, errorCode: code,
			isFatal: cf.isFatal, value: 0,
		})
	}

	return cleared
}

func (t *dcgmTracker) appendWatchRecoveries(wk dcgmWatchKey, cleared []dcgmActiveFault, watchWide bool, p *dcgmPlan) {
	seen := map[string]bool{}

	for _, cf := range cleared {
		var codes []string

		msg := wk.checkName + " reported no errors"

		if !watchWide {
			codes = []string{cf.code}
			msg = fmt.Sprintf("%s no longer reports %s", wk.checkName, cf.code)
		}

		// A watch-wide recovery clears all codes with the same published identity.
		for _, pci := range cf.publishedPCI {
			if watchWide && seen[pci] {
				continue
			}

			seen[pci] = true
			p.events = append(p.events, t.buildEvent(
				wk.checkName, true, false, pb.RecommendedAction_NONE, codes, gpuEntities(pci, wk.gpuUUID), msg,
			))
		}
	}
}

func (t *dcgmTracker) commit(p dcgmPlan) {
	maps.Copy(t.watches, p.watchUpdates)

	t.outages = p.outages
	t.inventory = p.inventory

	for _, g := range p.gaugeUpdates {
		t.setGauge(g)
	}
}

func (t *dcgmTracker) setGauge(g dcgmGaugeUpdate) {
	metrics.DCGMActiveFaults.WithLabelValues(
		t.nodeName, g.checkName, g.gpuUUID, g.errorCode,
		strconv.FormatBool(g.isFatal), t.strategy.String(),
	).Set(g.value)
}

func (t *dcgmTracker) buildEvent(
	checkName string,
	healthy bool,
	fatal bool,
	action pb.RecommendedAction,
	errorCodes []string,
	entities []*pb.Entity,
	message string,
) *pb.HealthEvent {
	md := map[string]string{}
	if !healthy {
		// After a restart this can be the only repeat of an open NodeHealth fault.
		md[model.MetadataForcePublish] = "true"
	}

	if t.chassisSerial != nil {
		if serial := t.chassisSerial(); serial != "" {
			md[metadataChassisSerial] = serial
		}
	}

	return &pb.HealthEvent{
		Version:            1,
		Agent:              t.agent,
		NodeName:           t.nodeName,
		ComponentClass:     DCGMComponentClass,
		CheckName:          checkName,
		IsFatal:            fatal,
		IsHealthy:          healthy,
		Message:            message,
		RecommendedAction:  action,
		ErrorCode:          errorCodes,
		EntitiesImpacted:   entities,
		Metadata:           md,
		ProcessingStrategy: t.strategy,
	}
}

func extractDCGMGPUUUID(r verdict.Result) string {
	if id := r.ObservedStrings[dcgmObservedGPUID]; strings.HasPrefix(id, gpuUUIDPrefix) {
		return id
	}

	if i := slices.IndexFunc(r.AffectedEntities, func(e string) bool {
		return strings.HasPrefix(e, gpuUUIDPrefix)
	}); i >= 0 {
		return r.AffectedEntities[i]
	}

	return ""
}

func compareWatchKey(a, b dcgmWatchKey) int {
	return cmp.Or(
		cmp.Compare(a.gpuUUID, b.gpuUUID),
		cmp.Compare(a.pciFallback, b.pciFallback),
		cmp.Compare(a.checkName, b.checkName),
	)
}
