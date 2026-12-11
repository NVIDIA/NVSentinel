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
	"strings"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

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
	code              string
	severity          dcgmSeverity
	isFatal           bool
	action            pb.RecommendedAction
	strategy          pb.ProcessingStrategy
	publishedEntities [][]*pb.Entity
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
	pci            string
	incomplete     bool
	faults         map[string]dcgmObservedFault
	suppressedWarn map[string]bool
}

type dcgmGaugeUpdate struct {
	checkName string
	gpuUUID   string
	errorCode string
	isFatal   bool
	strategy  pb.ProcessingStrategy
	value     float64
}

type dcgmPlan struct {
	events           []*pb.HealthEvent
	watchUpdates     map[dcgmWatchKey]*dcgmWatchState
	connCommit       *dcgmConnCommit
	gpuOutageCommits map[string]*dcgmGPUOutageCommit
	gaugeUpdates     []dcgmGaugeUpdate
	stateChanged     bool
}

type dcgmTracker struct {
	agent                  string
	nodeName               string
	strategy               pb.ProcessingStrategy
	collectionFailureAfter time.Duration
	now                    func() time.Time
	chassisSerial          func() string
	policy                 *dcgmPolicy

	watches map[dcgmWatchKey]*dcgmWatchState
	gpuPCI  map[string]string

	connFailingSince time.Time
	connRaised       bool
	connStrategy     pb.ProcessingStrategy
	connBaselined    bool

	gpuFailing map[string]*dcgmGPUOutage

	archSkipLogged bool
}

func newDCGMTracker(cfg Config) (*dcgmTracker, error) {
	policy, err := newDCGMPolicy(cfg.DCGM.SuppressedErrorCodes, cfg.DCGM.ActionOverrides)
	if err != nil {
		return nil, err
	}

	strategy := cfg.DCGM.ProcessingStrategy
	if strategy == pb.ProcessingStrategy_UNSPECIFIED {
		strategy = cfg.ProcessingStrategy
	}

	if strategy == pb.ProcessingStrategy_UNSPECIFIED {
		strategy = pb.ProcessingStrategy_STORE_ONLY
	}

	t := &dcgmTracker{
		agent:                  cfg.Agent,
		nodeName:               cfg.NodeName,
		strategy:               strategy,
		collectionFailureAfter: cfg.CollectionFailureAfter,
		now:                    cfg.Now,
		chassisSerial:          cfg.DCGM.ChassisSerial,
		policy:                 policy,
		watches:                map[dcgmWatchKey]*dcgmWatchState{},
		gpuPCI:                 map[string]string{},
		gpuFailing:             map[string]*dcgmGPUOutage{},
	}

	t.applySavedState(cfg.SavedState)

	return t, nil
}

// dcgmSnapshot is the classified DCGM portion of a single NVHV verdict.
type dcgmSnapshot struct {
	dcgmBusy              bool
	dcgmResultCount       int
	archSkippedCount      int
	otherSkippedCount     int
	hasSourceFailure      bool
	sourceFailureMsg      string
	hasMissingUUIDOrOther bool
	evaluatedGPUs         map[string]bool
	truncatedGPUs         map[string]bool
	perGPUUnknown         map[string]dcgmGPUUnknownInfo
	watchPolls            map[dcgmWatchKey]*dcgmWatchPoll
}

type dcgmGPUUnknownInfo struct {
	message string
	pci     string
}

func (t *dcgmTracker) plan(v *verdict.Verdict) dcgmPlan {
	snap := t.classify(v)

	var p dcgmPlan

	// Whole-DCGM outage: nv-hostengine unreachable, stuck, or zero checks evaluated
	// (excluding unsupported GPU architecture skips where all DCGM checks skipped
	// solely due to SIGNAL_UNAVAILABLE_ARCHITECTURE).
	if snap.isWholeOutage() {
		t.archSkipLogged = false
		t.planConnectivityOutage(snap, &p)

		return p
	}

	// All dcgm_health_* checks skipped solely due to SIGNAL_UNAVAILABLE_ARCHITECTURE.
	if snap.dcgmResultCount == 0 && snap.archSkippedCount > 0 && snap.otherSkippedCount == 0 {
		if !t.archSkipLogged {
			slog.Warn("All DCGM health checks were skipped due to unsupported GPU architecture",
				"node", t.nodeName, "skipped", snap.archSkippedCount)
			t.archSkipLogged = true
		}

		return p
	}

	t.archSkipLogged = false
	t.recordCollectionErrorMetrics(snap)

	if len(snap.evaluatedGPUs) > 0 {
		t.planConnectivityHealthy(&p)
	}

	incompleteGlobal := snap.hasSourceFailure || snap.hasMissingUUIDOrOther
	t.planWatches(snap, incompleteGlobal, &p)
	t.planGPUOutages(snap, incompleteGlobal, &p)

	return p
}

func (s dcgmSnapshot) isWholeOutage() bool {
	if s.dcgmBusy {
		return true
	}

	if (s.hasSourceFailure || s.hasMissingUUIDOrOther) &&
		len(s.evaluatedGPUs) == 0 && len(s.perGPUUnknown) == 0 &&
		len(s.truncatedGPUs) == 0 && len(s.watchPolls) == 0 {
		return true
	}

	return s.dcgmResultCount == 0 && (s.archSkippedCount == 0 || s.otherSkippedCount > 0)
}

func (t *dcgmTracker) classify(v *verdict.Verdict) dcgmSnapshot {
	snap := dcgmSnapshot{
		evaluatedGPUs: map[string]bool{},
		truncatedGPUs: map[string]bool{},
		perGPUUnknown: map[string]dcgmGPUUnknownInfo{},
		watchPolls:    map[dcgmWatchKey]*dcgmWatchPoll{},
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

	if r.SkipReason == verdict.SkipReasonArchUnsupported {
		snap.archSkippedCount++

		return
	}

	snap.otherSkippedCount++
}

func (t *dcgmTracker) classifyResult(r verdict.Result, snap *dcgmSnapshot) {
	spec := lookupDCGMCheck(r.CheckID, r.Category)

	if r.Severity == verdict.Unknown || isCollectionFailure(r) {
		t.classifyUnknownResult(r, spec, snap)

		return
	}

	gpuUUID := extractDCGMGPUUUID(r)
	pci := normalizeDCGMPCI(r.ObservedStrings[dcgmObservedPCIAddress])

	if gpuUUID == "" {
		snap.hasMissingUUIDOrOther = true

		// Hold baselines and recoveries for unnamed GPUs, but still publish
		// observed faults with COMPONENT_RESET falling back to RESTART_VM.
		if r.Severity != verdict.Critical && r.Severity != verdict.Warning {
			return
		}

		wk := dcgmWatchKey{pciFallback: pci, checkName: spec.watchName}
		wp := ensureWatchPoll(snap, wk, pci)
		wp.incomplete = true

		t.classifyEvaluatedResult(r, spec, "", wp)

		return
	}

	if pci != "" {
		t.gpuPCI[gpuUUID] = pci
	}

	snap.evaluatedGPUs[gpuUUID] = true

	wk := dcgmWatchKey{gpuUUID: gpuUUID, checkName: spec.watchName}
	wp := ensureWatchPoll(snap, wk, pci)

	t.classifyEvaluatedResult(r, spec, gpuUUID, wp)
}

func ensureWatchPoll(snap *dcgmSnapshot, wk dcgmWatchKey, pci string) *dcgmWatchPoll {
	wp := snap.watchPolls[wk]
	if wp == nil {
		wp = &dcgmWatchPoll{faults: map[string]dcgmObservedFault{}}
		snap.watchPolls[wk] = wp
	}

	if pci != "" {
		wp.pci = pci
	}

	return wp
}

func (t *dcgmTracker) classifyUnknownResult(r verdict.Result, spec dcgmCheckSpec, snap *dcgmSnapshot) {
	msg := strings.Join(r.Messages, "; ")

	if gpuUUID := findGPUUUID(r.AffectedEntities); gpuUUID != "" {
		wk := dcgmWatchKey{gpuUUID: gpuUUID, checkName: spec.watchName}
		wp := snap.watchPolls[wk]

		if wp == nil {
			wp = &dcgmWatchPoll{faults: map[string]dcgmObservedFault{}}
			snap.watchPolls[wk] = wp
		}

		wp.incomplete = true

		if strings.Contains(msg, dcgmTruncationFragment) {
			snap.truncatedGPUs[gpuUUID] = true

			return
		}

		if _, exists := snap.perGPUUnknown[gpuUUID]; !exists {
			snap.perGPUUnknown[gpuUUID] = dcgmGPUUnknownInfo{
				message: msg,
				pci:     extractPCIFromMessages(r.Messages),
			}
		}

		return
	}

	if slices.Contains(r.AffectedEntities, dcgmSourceEntity) {
		snap.hasSourceFailure = true
		if snap.sourceFailureMsg == "" {
			snap.sourceFailureMsg = msg
		}

		return
	}

	snap.hasMissingUUIDOrOther = true
	if snap.sourceFailureMsg == "" {
		snap.sourceFailureMsg = msg
	}
}

func (t *dcgmTracker) classifyEvaluatedResult(
	r verdict.Result, spec dcgmCheckSpec, gpuUUID string, wp *dcgmWatchPoll,
) {
	switch r.Severity {
	case verdict.Pass:
		return
	case verdict.Info:
		wp.incomplete = true

		return
	case verdict.Warning:
		if spec.catchAll {
			t.classifyCatchAll(r, gpuUUID, wp)

			return
		}

		t.addKnownCode(
			spec.errorCode, dcgmSeverityWarn, pb.RecommendedAction_NONE, gpuUUID, strings.Join(r.Messages, "; "), wp,
		)
	case verdict.Critical:
		if spec.catchAll {
			t.classifyCatchAll(r, gpuUUID, wp)

			return
		}

		t.addKnownCode(
			spec.errorCode, dcgmSeverityFail, recommendedAction(r), gpuUUID, strings.Join(r.Messages, "; "), wp,
		)
	case verdict.Unknown:
		wp.incomplete = true
	}
}

func (t *dcgmTracker) addKnownCode(
	code string,
	sev dcgmSeverity,
	defaultFailAction pb.RecommendedAction,
	gpuUUID string,
	msg string,
	wp *dcgmWatchPoll,
) {
	if t.policy.isSuppressed(code, sev) {
		metrics.DCGMSuppressedIncidents.WithLabelValues(t.nodeName, code).Inc()

		if sev == dcgmSeverityWarn {
			if wp.suppressedWarn == nil {
				wp.suppressedWarn = map[string]bool{}
			}

			wp.suppressedWarn[code] = true
		}

		return
	}

	action := pb.RecommendedAction_NONE
	if sev == dcgmSeverityFail {
		action = defaultFailAction
	}

	if override, ok := t.policy.overrideAction(code, sev); ok {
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

func (t *dcgmTracker) classifyCatchAll(r verdict.Result, gpuUUID string, wp *dcgmWatchPoll) {
	rawCodes := r.ObservedIntMaps[dcgmObservedUnknownCode]
	if len(rawCodes) == 0 {
		slog.Warn("DCGM catch-all check reported WARNING without dcgm_unknown_codes; holding recovery",
			"node", t.nodeName, "check", r.CheckID, "gpu", gpuUUID)

		wp.incomplete = true

		return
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

		t.addCatchAllCode(num, sev, gpuUUID, msg, wp)
	}
}

func (t *dcgmTracker) addCatchAllCode(
	codeNum int64, sev dcgmSeverity, gpuUUID, msg string, wp *dcgmWatchPoll,
) {
	knownName, known := dcgmCodeNames[codeNum]
	if !known {
		// Unnamed numeric codes cannot be overridden or suppressed; FAIL fails
		// closed to CONTACT_SUPPORT and WARN maps to NONE.
		action := pb.RecommendedAction_NONE
		if sev == dcgmSeverityFail {
			action = pb.RecommendedAction_CONTACT_SUPPORT
		}

		recordObservedFault(wp, dcgmObservedFault{
			code:     strconv.FormatInt(codeNum, 10),
			severity: sev,
			isFatal:  action != pb.RecommendedAction_NONE,
			action:   action,
			message:  msg,
		})

		return
	}

	t.addKnownCode(knownName, sev, pb.RecommendedAction_CONTACT_SUPPORT, gpuUUID, msg, wp)
}

func recordObservedFault(wp *dcgmWatchPoll, obs dcgmObservedFault) {
	if prev, ok := wp.faults[obs.code]; ok && prev.severity > obs.severity {
		return
	}

	wp.faults[obs.code] = obs
}

func (t *dcgmTracker) planWatches(snap dcgmSnapshot, incompleteGlobal bool, p *dcgmPlan) {
	keys := slices.SortedFunc(maps.Keys(snap.watchPolls), compareWatchKey)

	for _, wk := range keys {
		wp := snap.watchPolls[wk]
		complete := !wp.incomplete && !incompleteGlobal && !snap.truncatedGPUs[wk.gpuUUID]
		t.reconcileWatch(wk, wp, complete, p)
	}
}

func (t *dcgmTracker) reconcileWatch(
	wk dcgmWatchKey, wp *dcgmWatchPoll, complete bool, p *dcgmPlan,
) {
	prev := t.watches[wk]
	next := prev.clone()
	pci := wp.pci

	if pci == "" {
		pci = t.gpuPCI[wk.gpuUUID]
	}

	entities := dcgmEntities(pci, wk.gpuUUID)
	changed := false

	for _, code := range slices.Sorted(maps.Keys(wp.faults)) {
		obs := wp.faults[code]
		if t.applyObservedFault(wk, next, obs, entities, p) {
			changed = true
		}
	}

	if complete && t.applyWatchRecoveryOrBaseline(wk, next, wp, entities, p) {
		changed = true
	}

	if changed {
		if p.watchUpdates == nil {
			p.watchUpdates = map[dcgmWatchKey]*dcgmWatchState{}
		}

		p.watchUpdates[wk] = next
	}
}

func (t *dcgmTracker) applyObservedFault(
	wk dcgmWatchKey, next *dcgmWatchState, obs dcgmObservedFault, entities []*pb.Entity, p *dcgmPlan,
) bool {
	prevFault, exists := next.active[obs.code]
	if exists {
		// An active fatal FAIL fault never downgrades to WARN until PASS.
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
			isFatal: prevFault.isFatal, strategy: prevFault.strategy, value: 0,
		})
	}

	publishedEntities := appendPublishedEntities(prevFault.publishedEntities, entities)

	next.active[obs.code] = dcgmActiveFault{
		code:              obs.code,
		severity:          obs.severity,
		isFatal:           obs.isFatal,
		action:            obs.action,
		strategy:          t.strategy,
		publishedEntities: publishedEntities,
	}

	p.events = append(p.events, t.buildEvent(
		wk.checkName, false, obs.isFatal, obs.action, []string{obs.code}, entities, obs.message, t.strategy,
	))
	p.gaugeUpdates = append(p.gaugeUpdates, dcgmGaugeUpdate{
		checkName: wk.checkName, gpuUUID: wk.gpuUUID, errorCode: obs.code,
		isFatal: obs.isFatal, strategy: t.strategy, value: 1,
	})

	return true
}

func (t *dcgmTracker) applyWatchRecoveryOrBaseline(
	wk dcgmWatchKey,
	next *dcgmWatchState,
	wp *dcgmWatchPoll,
	entities []*pb.Entity,
	p *dcgmPlan,
) bool {
	wasBaselined := next.baselined
	next.baselined = true

	if !wasBaselined && len(next.active) == 0 {
		p.events = append(p.events, t.buildEvent(
			wk.checkName, true, false, pb.RecommendedAction_NONE, nil, entities,
			fmt.Sprintf("%s reported no errors", wk.checkName), t.strategy,
		))

		return true
	}

	cleared := collectClearedWatchFaults(wk, next, wp, p)
	if len(cleared) == 0 {
		return !wasBaselined
	}

	if len(next.active) > 0 {
		t.appendPerCodeRecoveries(wk, cleared, p)

		return true
	}

	// Emit one watch-wide healthy event per distinct published entity set so
	// recovery matches fault-quarantine, k8s_connector, and NodeHealth even if
	// PCI was omitted when a fault was published and appeared later.
	for _, recoveryEntities := range distinctPublishedEntities(cleared) {
		p.events = append(p.events, t.buildEvent(
			wk.checkName, true, false, pb.RecommendedAction_NONE, nil, recoveryEntities,
			fmt.Sprintf("%s reported no errors", wk.checkName), t.strategy,
		))
	}

	return true
}

func collectClearedWatchFaults(
	wk dcgmWatchKey, next *dcgmWatchState, wp *dcgmWatchPoll, p *dcgmPlan,
) []dcgmActiveFault {
	var cleared []dcgmActiveFault

	for _, code := range slices.Sorted(maps.Keys(next.active)) {
		cf := next.active[code]
		if _, stillActive := wp.faults[code]; stillActive {
			continue
		}

		// A suppressed WARN still means the fault has not returned to PASS:
		// keep any active fatal FAIL in place until PASS.
		if cf.isFatal && cf.severity == dcgmSeverityFail && wp.suppressedWarn[code] {
			continue
		}

		cleared = append(cleared, cf)

		delete(next.active, code)

		p.gaugeUpdates = append(p.gaugeUpdates, dcgmGaugeUpdate{
			checkName: wk.checkName, gpuUUID: wk.gpuUUID, errorCode: code,
			isFatal: cf.isFatal, strategy: cf.strategy, value: 0,
		})
	}

	return cleared
}

func (t *dcgmTracker) appendPerCodeRecoveries(wk dcgmWatchKey, cleared []dcgmActiveFault, p *dcgmPlan) {
	for _, cf := range cleared {
		for _, recoveryEntities := range cf.publishedEntities {
			p.events = append(p.events, t.buildEvent(
				wk.checkName, true, false, pb.RecommendedAction_NONE, []string{cf.code}, recoveryEntities,
				fmt.Sprintf("%s no longer reports %s", wk.checkName, cf.code), t.strategy,
			))
		}
	}
}

func appendPublishedEntities(existing [][]*pb.Entity, entities []*pb.Entity) [][]*pb.Entity {
	key := entityListKey(entities)
	for _, prev := range existing {
		if entityListKey(prev) == key {
			return slices.Clone(existing)
		}
	}

	out := make([][]*pb.Entity, 0, len(existing)+1)
	out = append(out, existing...)
	out = append(out, entities)

	return out
}

func distinctPublishedEntities(cleared []dcgmActiveFault) [][]*pb.Entity {
	seen := map[string]bool{}

	var out [][]*pb.Entity

	for _, cf := range cleared {
		for _, entities := range cf.publishedEntities {
			key := entityListKey(entities)
			if seen[key] {
				continue
			}

			seen[key] = true

			out = append(out, entities)
		}
	}

	return out
}

func entityListKey(entities []*pb.Entity) string {
	var b strings.Builder

	for i, e := range entities {
		if i > 0 {
			b.WriteByte(',')
		}

		b.WriteString(e.GetEntityType())
		b.WriteByte('=')
		b.WriteString(e.GetEntityValue())
	}

	return b.String()
}

func (t *dcgmTracker) commit(p dcgmPlan) {
	for wk, ws := range p.watchUpdates {
		t.watches[wk] = ws
	}

	t.commitOutages(p)

	for _, g := range p.gaugeUpdates {
		metrics.DCGMActiveFaults.WithLabelValues(
			t.nodeName, g.checkName, g.gpuUUID, g.errorCode,
			strconv.FormatBool(g.isFatal), g.strategy.String(),
		).Set(g.value)
	}
}

func (t *dcgmTracker) buildEvent(
	checkName string,
	healthy bool,
	fatal bool,
	action pb.RecommendedAction,
	errorCodes []string,
	entities []*pb.Entity,
	message string,
	strategy pb.ProcessingStrategy,
) *pb.HealthEvent {
	var md map[string]string

	if t.chassisSerial != nil {
		if serial := t.chassisSerial(); serial != "" {
			md = map[string]string{"chassis_serial": serial}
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
		GeneratedTimestamp: timestamppb.New(t.now()),
		ProcessingStrategy: strategy,
	}
}

func dcgmEntities(pci, gpuUUID string) []*pb.Entity {
	var out []*pb.Entity

	if pci != "" {
		out = append(out, &pb.Entity{EntityType: entityPCI, EntityValue: pci})
	}

	if gpuUUID != "" {
		out = append(out, &pb.Entity{EntityType: entityGPUUUID, EntityValue: gpuUUID})
	}

	return out
}

func extractDCGMGPUUUID(r verdict.Result) string {
	if id := r.ObservedStrings[dcgmObservedGPUID]; strings.HasPrefix(id, gpuUUIDPrefix) {
		return id
	}

	return findGPUUUID(r.AffectedEntities)
}

func findGPUUUID(entities []string) string {
	for _, e := range entities {
		if strings.HasPrefix(e, gpuUUIDPrefix) {
			return e
		}
	}

	return ""
}

func compareWatchKey(a, b dcgmWatchKey) int {
	if c := strings.Compare(a.gpuUUID, b.gpuUUID); c != 0 {
		return c
	}

	if c := strings.Compare(a.pciFallback, b.pciFallback); c != 0 {
		return c
	}

	return strings.Compare(a.checkName, b.checkName)
}
