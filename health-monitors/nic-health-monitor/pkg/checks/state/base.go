// Copyright (c) 2025, NVIDIA CORPORATION.  All rights reserved.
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

package state

import (
	"fmt"
	"log/slog"
	"maps"
	"strconv"
	"strings"
	"time"

	pb "github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/health-monitors/nic-health-monitor/pkg/checks"
	"github.com/nvidia/nvsentinel/health-monitors/nic-health-monitor/pkg/config"
	"github.com/nvidia/nvsentinel/health-monitors/nic-health-monitor/pkg/discovery"
	"github.com/nvidia/nvsentinel/health-monitors/nic-health-monitor/pkg/metrics"
	"github.com/nvidia/nvsentinel/health-monitors/nic-health-monitor/pkg/statefile"
	"github.com/nvidia/nvsentinel/health-monitors/nic-health-monitor/pkg/sysfs"
	"github.com/nvidia/nvsentinel/health-monitors/nic-health-monitor/pkg/topology"
)

// linkLayerStrategy defines the per-check hooks that differ between
// InfiniBand and Ethernet state checks. The baseStateCheck delegates to
// these methods wherever the two checks diverge.
type linkLayerStrategy interface {
	checkName() string
	linkLayer() string
	formatDeviceDisappearance(device string) string
	formatPortDisappearance(device string, port int) string

	// outstandingPortEvent rebuilds the unhealthy event for a port reported
	// earlier and still unhealthy, with the severity it was reported with,
	// so reassertOutstanding can deliver it to a recreated Node.
	outstandingPortEvent(current portSnapshot, fatal bool) *pb.HealthEvent

	// confirmsOutstandingPort reports whether the port's current unhealthy
	// state is one the check reports with the recorded severity. A state
	// the check ignores or reports less severely does not confirm it.
	confirmsOutstandingPort(current portSnapshot, fatal bool) bool
}

// baseStateCheck holds the fields and methods shared by both
// InfiniBandStateCheck and EthernetStateCheck. Each concrete check
// embeds this struct and sets the strategy to itself so the shared
// methods can call back into per-check hooks.
type baseStateCheck struct {
	nodeName           string
	reader             sysfs.Reader
	cfg                *config.Config
	processingStrategy pb.ProcessingStrategy
	classifier         *topology.Classifier

	state                *statefile.Manager
	emitHealthyBaselines bool

	previousDevices map[string]bool
	previousPorts   map[string]portSnapshot

	// anomalousLatch is the set of cards currently reported anomalous
	// via a FATAL card-homogeneity event. Latched cards stay silent
	// until they recover (present + decisive group + at/above mode),
	// which emits the matching card-healthy event. Persisted to the
	// state file — where it survives pod restarts, reboots, and
	// discovery-scope changes — so nothing can orphan a card entity
	// held by fault-quarantine.
	anomalousLatch map[string]bool

	// disappearedLatch tracks device-level FATALs that still need a healthy
	// re-enumeration event. deviceMissCounts debounces confirmed enumeration
	// absences before creating such a FATAL.
	disappearedLatch map[string]bool
	deviceMissCounts map[string]int

	// disappearedPortLatch tracks port-level disappearance FATALs (port
	// gone from a still-present device), keyed by portKey. Each entry
	// needs a healthy observation of the reappeared port to clear it —
	// without the latch, a reappearing port is first-seen and its
	// healthy event would be suppressed, orphaning the FATAL downstream.
	// Persisted (with this-boot provenance) so both the recovery and the
	// baseline replay survive pod restarts.
	disappearedPortLatch map[string]statefile.DisappearedPortFlag

	// windowLatchedDisappearances marks device-disappearance latches
	// observed by the CURRENT BOOT's monitoring (as opposed to latches
	// carried over from a previous boot). A pending baseline
	// reconciliation replays marked latches — their evidence is current —
	// and drops unmarked ones with the clear. Seeded from the persisted
	// ObservedThisBoot flag so provenance survives pod restarts; the
	// boot-change load zeroes it. Staged with disappearedLatch: the
	// re-report to a recreated Node skips unmarked latches, so a poll that
	// is discarded must not keep a marker change that its latch change
	// does not keep.
	windowLatchedDisappearances map[string]bool

	// exemptionLogged de-duplicates the informational management-sibling
	// exemption log: the classification is static for a process lifetime,
	// so each card is logged once rather than every poll. Logging state
	// only — deliberately outside the transactional commit.
	exemptionLogged map[string]bool

	// saveFailed records that the last state-file Save failed, so the
	// next committed poll retries even when nothing changed. Persistence
	// bookkeeping only — deliberately outside the transactional commit.
	saveFailed bool

	// firstPollDeferrals counts consecutive polls deferred because the
	// first enumeration included unreadable devices. Poll bookkeeping,
	// deliberately outside the transactional commit (like saveFailed).
	firstPollDeferrals int

	// portHeldSince records when each port held by the port-state hold-down
	// was first seen unhealthy. Like firstPollDeferrals it is kept outside
	// the transactional commit, so a discarded poll neither restarts a hold
	// nor delays an event that is due. An entry is dropped when its port is
	// next read healthy or already reported. It is not persisted: a restart
	// restarts any hold in progress.
	portHeldSince map[string]time.Time
	now           func() time.Time

	// suppressedSince records when the first-poll peer-evidence gate
	// suppressed each still-unhealthy port, so stateCheck.
	// suppressedPortReportAfter can report it once it has stayed unhealthy
	// that long. Transactional like the latches, and persisted with the
	// port snapshots so a restart does not restart the wait.
	suppressedSince map[string]time.Time

	// suppressionWaiting holds this poll's suppression timers that must not
	// report yet because discovery is uncertain. See waitingSuppressions.
	suppressionWaiting map[string]bool

	// book records the outstanding reported faults and the Node UID each
	// was delivered to (see reportBook). Transactional like the latches and
	// persisted with them. nodeUIDs is where the current Node UID is read,
	// once per poll into pollNodeUID.
	book        reportBook
	nodeUIDs    checks.NodeUIDSource
	pollNodeUID string

	pending *statePollCommit

	strategy linkLayerStrategy
}

const deviceMissThreshold = 3

type statePollCommit struct {
	devices              map[string]bool
	ports                map[string]portSnapshot
	anomalousLatch       map[string]bool
	disappearedLatch     map[string]bool
	disappearedPortLatch map[string]statefile.DisappearedPortFlag
	deviceMissCounts     map[string]int
	suppressedSince      map[string]time.Time
	windowLatched        map[string]bool
	book                 reportBook
	linkLayer            string

	// baselineRan records that this poll performed the baseline
	// reconciliation (check-scoped clear + replay), so Commit can retire
	// the pending-baseline flag. Deferred or partial polls leave it
	// false and the baseline stays owed.
	baselineRan bool
}

// seedFromPersistedState pre-populates previousPorts and previousDevices
// from the persisted state file so the first Run after a pod restart
// behaves like a subsequent poll (recovery events for ports that
// transitioned while the pod was down). Does nothing when the state
// file reports a boot ID change or when the file is empty — in those
// cases the check falls back to the first-poll code paths.
func (b *baseStateCheck) seedFromPersistedState() {
	// The card-anomaly latch is seeded unconditionally: it survives
	// boot-ID and scope resets in the state file (an outstanding card
	// FATAL downstream doesn't stop being outstanding because the node
	// rebooted or the discovery scope changed), so the recovery event
	// can be emitted whenever positive evidence finally arrives.
	b.seedLatches()

	b.deviceMissCounts = b.state.DeviceMissCountsFor(b.strategy.linkLayer())
	b.exemptionLogged = make(map[string]bool)

	persisted := b.state.PortStatesFor(b.strategy.linkLayer())

	// Suppression times are restored before the pending-baseline return. A
	// reboot or scope change already dropped the port states, so the times
	// left here are from this boot. While a baseline is owed (a device stayed
	// unreadable), a pod restart must not restart the wait.
	b.suppressedSince = persistedSuppressionTimes(persisted)

	b.seedReportedPorts(persisted)

	if b.emitHealthyBaselines || len(persisted) == 0 {
		return
	}

	b.previousPorts = make(map[string]portSnapshot, len(persisted))

	for k, v := range persisted {
		b.previousPorts[k] = portSnapshot{
			Device:        v.Device,
			Port:          v.Port,
			State:         v.State,
			PhysicalState: v.PhysicalState,
		}
	}

	b.previousDevices = make(map[string]bool)
	for _, v := range persisted {
		b.previousDevices[v.Device] = true
	}

	slog.Info("Seeded state check from persisted state",
		"linkLayer", b.strategy.linkLayer(),
		"port_states", len(b.previousPorts),
		"known_devices", len(b.previousDevices),
	)
}

// seedLatches loads the persisted outstanding-fault latches and the Node UID
// each was reported to.
func (b *baseStateCheck) seedLatches() {
	b.book = newReportBook()

	b.anomalousLatch = make(map[string]bool)
	for card, flag := range b.state.AnomalousCardsFor(b.strategy.linkLayer()) {
		b.anomalousLatch[card] = true
		b.book.nodeUIDs[cardFault(card)] = flag.ReportedNodeUID
	}

	b.disappearedLatch = make(map[string]bool)
	b.windowLatchedDisappearances = make(map[string]bool)

	for device, flag := range b.state.DisappearedDevicesFor(b.strategy.linkLayer()) {
		b.disappearedLatch[device] = true
		b.book.nodeUIDs[deviceFault(device)] = flag.ReportedNodeUID

		if flag.ObservedThisBoot {
			b.windowLatchedDisappearances[device] = true
		}
	}

	b.disappearedPortLatch = make(map[string]statefile.DisappearedPortFlag)
	for _, flag := range b.state.DisappearedPortsFor(b.strategy.linkLayer()) {
		key := portKey(flag.Device, flag.Port)
		b.book.nodeUIDs[portGoneFault(key)] = flag.ReportedNodeUID

		// The UID lives in the report book; persistState writes it back.
		flag.ReportedNodeUID = ""
		b.disappearedPortLatch[key] = flag
	}
}

// applyPortHoldDown holds back a port that has just turned unhealthy until it
// has stayed unhealthy for stateCheck.portStateHoldDown. A held port is
// presented with its last reported (healthy) snapshot and counted active on
// its card, so neither its port event nor its card's homogeneity verdict
// changes. Once the hold-down has elapsed, the real snapshot goes through and
// the usual transition is reported. A port that recovers first is counted in
// PortStateBlips and never reported. A port that was not read this poll (its
// device unreadable or missing) keeps its hold. Off when the hold-down is zero.
func (b *baseStateCheck) applyPortHoldDown(
	currentPorts map[string]portSnapshot, cardActive map[string]int, portCard map[string]string,
	unreadable map[string]error,
) {
	holdDown := b.cfg.StateCheck.HoldDown
	if holdDown <= 0 {
		return
	}

	if b.portHeldSince == nil {
		b.portHeldSince = make(map[string]time.Time)
	}

	now := b.now()

	for key, current := range currentPorts {
		if _, retained := unreadable[current.Device]; retained {
			continue // last committed snapshot, not an observation
		}

		prev, held := b.holdPort(key, current, now, holdDown)
		if !held {
			continue
		}

		currentPorts[key] = prev

		if card, ok := portCard[key]; ok {
			cardActive[card]++
		}
	}
}

// holdPort updates one port's hold-down and reports whether its current
// snapshot is held back, returning the last reported snapshot to present
// instead.
func (b *baseStateCheck) holdPort(
	key string, current portSnapshot, now time.Time, holdDown time.Duration,
) (portSnapshot, bool) {
	since, held := b.portHeldSince[key]
	prev, hasPrev := b.previousPorts[key]
	reported := !hasPrev || !portIsHealthy(prev)

	if portIsHealthy(current) || reported {
		// The hold-down only gates a healthy-to-unhealthy edge.
		if held && !reported {
			slog.Info("Port recovered before the hold-down reported it",
				"check", b.strategy.checkName(), "device", current.Device, "port", current.Port,
				"unhealthyFor", now.Sub(since).Round(time.Millisecond))
			metrics.PortStateBlips.WithLabelValues(
				b.nodeName, b.strategy.checkName(), current.Device, strconv.Itoa(current.Port)).Inc()
		}

		delete(b.portHeldSince, key)

		return portSnapshot{}, false
	}

	if !held {
		since = now
		b.portHeldSince[key] = since
	}

	// Once due, the entry stays until the unhealthy state is committed, so a
	// discarded poll reports it again next time.
	return prev, now.Sub(since) < holdDown
}

func persistedSuppressionTimes(persisted map[string]statefile.PortStateSnapshot) map[string]time.Time {
	since := make(map[string]time.Time)

	for k, v := range persisted {
		if !v.SuppressedSince.IsZero() {
			since[k] = v.SuppressedSince
		}
	}

	return since
}

// recordSuppressedPort notes the first time the first-poll peer-evidence gate
// suppressed a port. The time is recorded even when
// stateCheck.suppressedPortReportAfter is zero: only suppressedPortDue reads
// the option. An operator who enables the option later, without a reboot,
// then gets the ports suppressed while it was off. The first-poll gate does
// not run again on a pod restart.
func (b *baseStateCheck) recordSuppressedPort(key string) {
	if b.suppressedSince == nil {
		b.suppressedSince = make(map[string]time.Time)
	}

	if _, ok := b.suppressedSince[key]; !ok {
		// Round(0) drops the monotonic reading and UTC matches what the
		// state file loads, so the persisted value compares equal.
		b.suppressedSince[key] = b.now().Round(0).UTC()
	}
}

// suppressedPortDue reports whether a port suppressed on the first poll has
// stayed unhealthy for stateCheck.suppressedPortReportAfter. The caller calls
// forgetSuppressedPort once it reports the port.
func (b *baseStateCheck) suppressedPortDue(key string, current portSnapshot) bool {
	if b.cfg.StateCheck.ReportSuppressedAfter <= 0 {
		return false
	}

	since, ok := b.suppressedSince[key]
	if !ok || portIsHealthy(current) || b.suppressionWaiting[key] {
		return false
	}

	if b.now().Sub(since) < b.cfg.StateCheck.ReportSuppressedAfter {
		return false
	}

	slog.Info("Reporting first-poll-suppressed port: still unhealthy",
		"check", b.strategy.checkName(), "device", current.Device, "port", current.Port,
		"state", current.State, "physState", current.PhysicalState,
		"unhealthyFor", b.now().Sub(since).Round(time.Second))

	return true
}

func (b *baseStateCheck) forgetSuppressedPort(key string) {
	delete(b.suppressedSince, key)
}

// pruneSuppressedPorts forgets ports that came up or are no longer present.
// A port that came up is handled by the usual transitions from then on.
func (b *baseStateCheck) pruneSuppressedPorts(currentPorts map[string]portSnapshot) {
	for key := range b.suppressedSince {
		if current, ok := currentPorts[key]; !ok || portIsHealthy(current) {
			delete(b.suppressedSince, key)
		}
	}
}

// suppressionExemptCards returns the cards whose down ports
// suppressedPortReportAfter must not report:
//   - cards the homogeneity check evaluated and found at or above their
//     group's mode, and cards exempt from peer comparison as management-NIC
//     siblings. Their down ports are expected, like the uncabled second port
//     of a dual-port card (#1379): reporting them would replace the node, and
//     the replacement has the same port down.
//   - cards with no compute-classified member. Storage and frontend ports
//     can be down by design with no peer to vouch for them, like the unused
//     frontend aux port on OCI BM.GPU.H100.8 (ADR-047), a lone storage card.
//     A card with an unreadable function is not exempt for this reason: the
//     function may be its compute member, like the mlx5 device beside a
//     GB300 SMI alias. waitingSuppressions holds its timers until a complete
//     poll classifies every member.
func suppressionExemptCards(
	agg pollAggregates,
	anomalousCards map[string]topology.CardAnomaly,
	evaluatedCards map[string]int,
	unreadable unreadableCards,
) map[string]bool {
	exempt := maps.Clone(agg.managementCards)
	if exempt == nil {
		exempt = make(map[string]bool)
	}

	for card := range evaluatedCards {
		if _, anomalous := anomalousCards[card]; !anomalous {
			exempt[card] = true
		}
	}

	for card := range agg.cardTotal {
		if !agg.computeCards[card] && !unreadable.has(card) {
			exempt[card] = true
		}
	}

	return exempt
}

// unreadableCards is the set of cards with a function that was not read this
// poll.
type unreadableCards struct {
	cards map[string]bool
	// unplaced is true when an unreadable device's card is unknown, so any
	// card may have an unreadable function.
	unplaced bool
}

func (u unreadableCards) has(card string) bool {
	return u.unplaced || u.cards[card]
}

// unreadableCardsOf places the unreadable devices on their cards. It reads
// only the PCI address: classifying a device whose port attributes cannot be
// read would cache a wrong role for the life of the pod.
func (b *baseStateCheck) unreadableCardsOf(unreadable map[string]error) unreadableCards {
	u := unreadableCards{cards: make(map[string]bool, len(unreadable))}

	for device := range unreadable {
		// LocatePCICard reads the PCI address again after a failed read, so
		// one transient failure does not leave the device unplaced.
		card, placed := b.classifier.LocatePCICard(device)
		u.unplaced = u.unplaced || !placed
		u.cards[card] = true
	}

	return u
}

// forgetExemptSuppressions drops the suppression timers of ports on exempt
// cards. A first poll can see a tie while cabled ports are still training,
// so a later poll that finds the card healthy drops its timer too.
func (b *baseStateCheck) forgetExemptSuppressions(portCard map[string]string, exempt map[string]bool) {
	for key := range b.suppressedSince {
		if card, ok := portCard[key]; ok && exempt[card] {
			slog.Info("Dropping first-poll suppression timer: card is exempt",
				"check", b.strategy.checkName(), "port_key", key, "card", card)
			delete(b.suppressedSince, key)
		}
	}
}

// waitingSuppressions returns the suppression timers that must not report
// this poll. While a device is unreadable the homogeneity vote does not run,
// so the peers cannot vouch for a card. A card with an active port may still
// be at its group's mode, like a healthy dual-port card whose second port is
// uncabled, so its timers wait for a complete poll. A card with no active
// port is below any nonzero mode, so no vote could vouch for it and its
// timers may report. That holds only when every function of the card was
// read: a card with an unreadable function, or any card when an unreadable
// device's card is unknown, waits too.
func (b *baseStateCheck) waitingSuppressions(
	agg pollAggregates, uncertain bool, unreadable unreadableCards,
) map[string]bool {
	if !uncertain || len(b.suppressedSince) == 0 {
		return nil
	}

	waiting := make(map[string]bool)

	for key := range b.suppressedSince {
		card, ok := agg.portCard[key]
		if !ok || unreadable.has(card) || agg.cardActive[card] > 0 {
			waiting[key] = true
		}
	}

	return waiting
}

// portIsHealthy reports whether a port snapshot is fully operational.
// Both link layers share the same healthy definition.
func portIsHealthy(snap portSnapshot) bool {
	return snap.State == checks.IBStateActive && snap.PhysicalState == checks.IBPhysLinkUp
}

// pollAggregates carries the link-layer-agnostic slice of one poll that
// the shared event-assembly pipeline consumes.
type pollAggregates struct {
	seenDevices     map[string]bool
	parsedDevices   map[string]bool
	currentDevices  map[string]bool
	currentPorts    map[string]portSnapshot
	cardActive      map[string]int
	cardTotal       map[string]int
	cardRole        map[string]topology.Role
	portCard        map[string]string
	managementCards map[string]bool
	uncertain       bool
	unreadable      map[string]error

	// computeCards records the cards with a compute member that has a port
	// on this check's link layer, independently of the role selected for
	// peer grouping. SMI aliases can have a storage role.
	computeCards map[string]bool
}

// buildEvents runs the shared per-poll event pipeline: the baseline
// clear first (when this is a baseline run), then disappearance
// handling (it may retain held devices and adds to discovery
// uncertainty), then the concrete check's per-port transitions, then
// port/device lifecycle recoveries and the card-homogeneity lifecycle.
//
// Card homogeneity is evaluated every poll: anomalies feed the
// first-poll per-port severity decision and drive the card-anomaly
// latch (FATAL on onset, card-healthy on recovery — see
// cardHomogeneityEvents). It is skipped while the inclusion override is
// active (peer-group statistics carry no signal over a pinned set, see
// overrideActive) and while discovery is uncertain (partial reads or
// held misses would make present cards look anomalous).
func (b *baseStateCheck) buildEvents(
	agg pollAggregates,
	baselineRun bool,
	portEvents func(anomalousCards map[string]topology.CardAnomaly) []*pb.HealthEvent,
) []*pb.HealthEvent {
	var clearEvents []*pb.HealthEvent

	if baselineRun {
		// The clear voids every fault this check reported; whatever this
		// poll reports again is recorded afresh.
		b.book = newReportBook()

		clearEvents = append(clearEvents, b.baselineClearEvent())
		clearEvents = append(clearEvents, b.reconcileDisappearanceLatches(agg)...)
		clear(b.anomalousLatch)
	}

	disappearanceEvents, heldMissingState := b.detectDeviceDisappearance(
		agg.seenDevices, agg.currentDevices, agg.currentPorts)
	discoveryUncertain := agg.uncertain || heldMissingState

	b.exemptManagementSiblingCards(agg)

	var anomalousCards map[string]topology.CardAnomaly

	var evaluatedCards map[string]int

	if !b.overrideActive() && !discoveryUncertain {
		anomalousCards, evaluatedCards = b.classifier.EvaluateCardHomogeneity(
			agg.cardActive, agg.cardTotal, agg.cardRole)
	}

	// Snapshot the disappearance latch before the port pass so devices it
	// consumes (via consumeDisappearanceRecovery) can be diffed afterwards
	// and given a device-scoped recovery. Latches added above by
	// detectDeviceDisappearance survive the pass and never appear in the
	// diff; latches consumed later by consumeReenumeratedDisappearances
	// emit their own device event and are still present at diff time.
	latchedBefore := maps.Clone(b.disappearedLatch)

	// Before the port pass, so a timer due this poll is not reported for an
	// exempt card; after it, because the first-poll gate records a timer for
	// every port it suppresses.
	unreadable := b.unreadableCardsOf(agg.unreadable)
	exempt := suppressionExemptCards(agg, anomalousCards, evaluatedCards, unreadable)
	b.forgetExemptSuppressions(agg.portCard, exempt)
	b.suppressionWaiting = b.waitingSuppressions(agg, discoveryUncertain, unreadable)

	events := clearEvents
	events = append(events, portEvents(anomalousCards)...)

	b.forgetExemptSuppressions(agg.portCard, exempt)

	events = append(events, disappearanceEvents...)
	events = append(events, b.detectPortDisappearance(agg.currentDevices, agg.currentPorts)...)
	events = append(events, b.deviceDisappearanceRecoveries(latchedBefore)...)
	events = append(events, b.consumeReenumeratedDisappearances(agg.parsedDevices, agg.currentDevices)...)
	events = append(events, b.consumeExemptCardLatches(agg.managementCards)...)

	if !b.overrideActive() && !discoveryUncertain {
		events = append(events, b.cardHomogeneityEvents(
			agg.cardActive, agg.cardRole, anomalousCards, evaluatedCards, baselineRun)...)
		events = append(events, b.releaseStaleFallbackLatches(agg, anomalousCards, evaluatedCards)...)
	}

	if !baselineRun {
		events = append(events, b.reassertOutstanding(agg, anomalousCards)...)
	}

	b.settleReportBook(agg.currentPorts)

	if baselineRun {
		// Each event stamps its own time.Now(); guard the clear-first
		// ordering against backward wall-clock steps.
		checks.EnsureClearPrecedesBatch(events)
	}

	return events
}

// exemptManagementSiblingCards removes cards that have a management-
// classified sibling function from the homogeneity inputs. Such a card
// is frontend plumbing: its active member is the excluded management
// NIC itself, so peer comparison would misread the remaining (often
// intentionally uncabled) function as a failure — with the active
// sibling excluded from counting, the card shows 0 active ports against
// a decisive peer mode (observed on OCI BM.GPU.L40S.4: eth0 excluded as
// the default-route NIC left card 0000:5a:00 counting 0 < mode 1,
// fataling its uncabled aux port on every node of the SKU). Exempt
// cards keep per-port runtime transition detection; they only opt out
// of peer-evidence verdicts. VF siblings do not exempt a card — they
// are skipped by discovery before classification and carry no frontend
// signal.
func (b *baseStateCheck) exemptManagementSiblingCards(agg pollAggregates) {
	for card := range agg.managementCards {
		if _, tracked := agg.cardTotal[card]; !tracked {
			continue
		}

		if !b.exemptionLogged[card] {
			b.exemptionLogged[card] = true

			slog.Info("Exempting card from peer comparison: sibling function is a management NIC",
				"card", card, "linkLayer", b.strategy.linkLayer())
		}

		delete(agg.cardActive, card)
		delete(agg.cardTotal, card)
		delete(agg.cardRole, card)
	}
}

// consumeExemptCardLatches clears outstanding card-anomaly latches for
// cards that are exempt from peer comparison (management sibling).
// Exempt cards are never evaluated again, so a held latch could never
// recover through cardHomogeneityEvents; the card-healthy event keeps
// the downstream FATAL from being orphaned. This also self-heals nodes
// latched before the exemption existed. Runs on the transactional
// candidate latch, so the clear commits only after publication.
func (b *baseStateCheck) consumeExemptCardLatches(managementCards map[string]bool) []*pb.HealthEvent {
	var events []*pb.HealthEvent

	for card := range b.anomalousLatch {
		if !managementCards[card] {
			continue
		}

		delete(b.anomalousLatch, card)

		slog.Info("Clearing card-anomaly latch: card is exempt from peer comparison",
			"card", card, "linkLayer", b.strategy.linkLayer())

		events = append(events, checks.NewHealthEvent(
			b.nodeName, b.strategy.checkName(),
			fmt.Sprintf("Card %s exempt from peer comparison (management NIC sibling); clearing anomaly", card),
			checks.DeviceEntities(card),
			false, true, pb.RecommendedAction_NONE, b.processingStrategy,
		))
	}

	return events
}

// consumeDisappearanceRecovery clears and reports a latched device
// disappearance. It is called only while evaluating a healthy port event; the
// transactional candidate maps ensure the clear is committed after publish.
func (b *baseStateCheck) consumeDisappearanceRecovery(device string) bool {
	if !b.disappearedLatch[device] {
		return false
	}

	delete(b.disappearedLatch, device)
	delete(b.windowLatchedDisappearances, device)

	return true
}

// consumePortDisappearanceRecovery clears and reports a latched port
// disappearance. Called while evaluating a healthy observation of the
// reappeared port; the transactional candidate map ensures the clear is
// committed only after publish. Without this, the reappeared port would
// be first-seen and its healthy event suppressed, orphaning the
// port-disappearance FATAL downstream.
func (b *baseStateCheck) consumePortDisappearanceRecovery(key string) bool {
	if _, latched := b.disappearedPortLatch[key]; !latched {
		return false
	}

	delete(b.disappearedPortLatch, key)

	slog.Info("Port recovered from disappearance; emitting recovery",
		"port_key", key, "linkLayer", b.strategy.linkLayer())

	return true
}

// deviceDisappearanceRecoveries emits a device-level healthy event for
// every disappearance latch the current poll's port evaluation consumed.
// The disappearance FATAL is device-scoped (NIC entity only), so its
// recovery must carry the identical entity set: consumers that require
// all of a healthy event's entities to match a stored condition entry
// (platform-connector's node conditions since PR #1468) can never clear
// the device entry from the port-scoped healthy alone. The port healthy
// emitted by the transition path still clears any port-scoped
// conditions; this event clears the device-scoped one.
func (b *baseStateCheck) deviceDisappearanceRecoveries(latchedBefore map[string]bool) []*pb.HealthEvent {
	var events []*pb.HealthEvent

	for device := range latchedBefore {
		if b.disappearedLatch[device] {
			continue // still latched: not consumed by this poll's port pass
		}

		slog.Info("Device recovered from disappearance; emitting device-scoped recovery",
			"device", device, "linkLayer", b.strategy.linkLayer())

		events = append(events, checks.NewHealthEvent(
			b.nodeName, b.strategy.checkName(),
			fmt.Sprintf("Device %s re-enumerated in sysfs", device),
			checks.DeviceEntities(device),
			false, true, pb.RecommendedAction_NONE, b.processingStrategy,
		))
	}

	return events
}

// consumeReenumeratedDisappearances clears disappearance latches for
// devices that were fully discovered again but expose no port of this
// check's link layer, emitting a device-level healthy event so the
// outstanding FATAL downstream is not orphaned. The per-port recovery
// path cannot reach such devices — they never produce a healthy port of
// this layer. This covers a device whose ports were reflashed to the
// sibling layer while it was absent, and latches created before device
// tracking became layer-scoped. Absent or unreadable devices are not in
// parsedDevices and hold the latch: no evidence, no verdict.
func (b *baseStateCheck) consumeReenumeratedDisappearances(
	parsedDevices, currentDevices map[string]bool,
) []*pb.HealthEvent {
	var events []*pb.HealthEvent

	for device := range b.disappearedLatch {
		if !parsedDevices[device] || currentDevices[device] {
			continue
		}

		delete(b.disappearedLatch, device)
		delete(b.windowLatchedDisappearances, device)

		slog.Info("Latched device re-enumerated without target-layer ports; emitting device recovery",
			"device", device, "linkLayer", b.strategy.linkLayer())

		events = append(events, checks.NewHealthEvent(
			b.nodeName, b.strategy.checkName(),
			fmt.Sprintf("Device %s re-enumerated in sysfs", device),
			checks.DeviceEntities(device),
			false, true, pb.RecommendedAction_NONE, b.processingStrategy,
		))
	}

	return events
}

// retainUnreadableDevices treats a device that was enumerated but could not
// be parsed as unknown, not absent. Its last committed device/port snapshots
// are carried into the candidate poll so neither disappearance nor a partial
// read can fabricate a state transition.
func (b *baseStateCheck) retainUnreadableDevices(
	unreadable map[string]error,
	seenDevices, currentDevices map[string]bool,
	currentPorts map[string]portSnapshot,
) {
	for device, err := range unreadable {
		seenDevices[device] = true
		delete(b.deviceMissCounts, device)

		if !b.previousDevices[device] {
			continue
		}

		currentDevices[device] = true
		for key, snap := range b.previousPorts {
			if snap.Device == device {
				currentPorts[key] = snap
			}
		}

		slog.Warn("Retaining last-known NIC state after incomplete sysfs read",
			"device", device, "linkLayer", b.strategy.linkLayer(), "error", err)
	}
}

// overrideActive reports whether the explicit inclusion override is
// configured. While active, discovery returns only operator-pinned
// devices: peer-group statistics are meaningless (the "group" is just
// the pinned set), so the card-homogeneity check is skipped and pinned
// devices are reported unconditionally — explicit operator intent is
// the evidence that the device is supposed to be up.
func (b *baseStateCheck) overrideActive() bool {
	return strings.TrimSpace(b.cfg.NicInclusionRegexOverride) != ""
}

// shouldMonitor is the device-level filter applied before any port work.
// It delegates to the predicate shared with the counter checks so state
// and counter monitoring can never diverge on device scope.
func (b *baseStateCheck) shouldMonitor(dev discovery.IBDevice) bool {
	return checks.EligibleDevice(&dev, b.classifier)
}

// reconcileDisappearanceLatches handles the device- and port-level
// disappearance latches on a baseline run. The check-scoped clear just
// voided every downstream condition this check ever reported, so:
//
//   - Latches observed by THIS boot's monitoring (persisted provenance,
//     survives pod restarts) carry current evidence: their FATALs are
//     re-asserted right after the clear and the latch is kept — unless
//     the entity is present again this poll, in which case the port
//     pass consumes the latch through the normal recovery path.
//   - Latches carried over from a previous boot are dropped with the
//     clear; anything still wrong on this boot re-latches through the
//     normal paths with entities that exist on this boot. This is what
//     heals conditions whose entities were renamed or removed across
//     the reboot.
func (b *baseStateCheck) reconcileDisappearanceLatches(agg pollAggregates) []*pb.HealthEvent {
	var events []*pb.HealthEvent

	for device := range b.disappearedLatch {
		if !b.windowLatchedDisappearances[device] {
			delete(b.disappearedLatch, device)
			continue
		}

		if agg.currentDevices[device] {
			continue // present again: the port pass consumes the latch
		}

		slog.Info("Baseline run: re-asserting window-latched device disappearance",
			"device", device, "linkLayer", b.strategy.linkLayer())

		events = append(events, b.deviceDisappearanceEvent(device))
	}

	for key, flag := range b.disappearedPortLatch {
		if !flag.ObservedThisBoot {
			delete(b.disappearedPortLatch, key)
			continue
		}

		if _, present := agg.currentPorts[key]; present {
			continue // reappeared: the port pass consumes the latch
		}

		slog.Info("Baseline run: re-asserting window-latched port disappearance",
			"device", flag.Device, "port", flag.Port, "linkLayer", b.strategy.linkLayer())

		events = append(events, b.portEvent(
			flag.Device, flag.Port,
			b.strategy.formatPortDisappearance(flag.Device, flag.Port),
			true, false, pb.RecommendedAction_REPLACE_VM,
		))
	}

	return events
}

// baselineClearEvent builds the check-scoped clear emitted once per
// baseline run (host reboot or discovery-scope change). See
// checks.NewBaselineClearEvent for the downstream semantics and the
// ordering guarantee.
func (b *baseStateCheck) baselineClearEvent() *pb.HealthEvent {
	slog.Info("Baseline run: clearing all prior downstream conditions for this check",
		"check", b.strategy.checkName(), "linkLayer", b.strategy.linkLayer())

	return checks.NewBaselineClearEvent(
		b.nodeName, b.strategy.checkName(),
		"Baseline reset (host reboot or discovery-scope change): "+
			"clearing all conditions previously reported by this check",
		b.processingStrategy,
	)
}

// deferFirstPoll implements the bounded first-poll deferral. A partial
// first enumeration cannot seed peer homogeneity or first-seen severity
// gating, so the first poll is deferred while any device is unreadable —
// but only for checks.FirstPollDeferralLimit consecutive polls. Beyond
// that the check proceeds with the readable subset: one permanently
// unreadable device (e.g., firmware wedged at boot) must not silently
// disable monitoring of every other NIC forever. Returns true when the
// caller should skip this poll.
func (b *baseStateCheck) deferFirstPoll(unreadable int) bool {
	if b.firstPollDeferrals >= checks.FirstPollDeferralLimit {
		if b.firstPollDeferrals == checks.FirstPollDeferralLimit {
			// Log the transition exactly once, not on every poll.
			b.firstPollDeferrals++

			slog.Warn("First-poll deferral limit reached; proceeding with readable devices only",
				"check", b.strategy.checkName(), "unreadable_devices", unreadable)
		}

		return false
	}

	b.firstPollDeferrals++

	metrics.FirstPollDeferred.WithLabelValues(b.nodeName, b.strategy.checkName()).Inc()
	slog.Warn("Deferring first poll: some devices are unreadable",
		"check", b.strategy.checkName(), "unreadable_devices", unreadable,
		"deferrals", b.firstPollDeferrals, "limit", checks.FirstPollDeferralLimit)

	return true
}

// portEvent builds a standard port-level HealthEvent (NIC + NICPort entities).
func (b *baseStateCheck) portEvent(
	device string, port int, message string,
	isFatal, isHealthy bool, action pb.RecommendedAction,
) *pb.HealthEvent {
	return checks.NewHealthEvent(
		b.nodeName, b.strategy.checkName(), message,
		checks.PortEntities(device, port),
		isFatal, isHealthy, action, b.processingStrategy,
	)
}

// cardHomogeneityEvents maintains the card-anomaly latch and returns the
// card-level events for this poll. Called every poll (not just the
// first) so card events have a full lifecycle — previously the FATAL
// card event had no recovery counterpart, permanently wedging any
// quarantine held by the card entity once the underlying ports came
// back.
//
//   - A card that just became anomalous (below its role group's decisive
//     mode) latches and emits one FATAL REPLACE_VM.
//   - A latched card that is positively evaluated again (present, group
//     decisive) and no longer below the mode unlatches and emits one
//     card-healthy recovery.
//   - Absent cards and indecisive groups (ties, all-down, <2 peers)
//     hold the latch: no evidence, no verdict. The latch persists
//     across reboots and scope changes, so held entries recover
//     whenever positive evidence finally arrives.
//   - On baseline runs (host reboot or discovery-scope change) every
//     healthy evaluated card additionally emits a card-healthy
//     baseline, clearing stale card entities whose latch was lost
//     (e.g., a corrupt state file).
//
// The anomalies/evaluated maps are computed once per poll by the caller
// (via classifier.EvaluateCardHomogeneity) and shared with the per-port
// first-poll severity decision so both views of "peer evidence" agree.
func (b *baseStateCheck) cardHomogeneityEvents(
	cardActive map[string]int,
	cardRole map[string]topology.Role,
	anomalies map[string]topology.CardAnomaly,
	evaluated map[string]int,
	baselineRun bool,
) []*pb.HealthEvent {
	var events []*pb.HealthEvent

	for card, a := range anomalies {
		if b.anomalousLatch[card] {
			continue // already reported; stay silent until recovery
		}

		b.anomalousLatch[card] = true

		slog.Warn("Card homogeneity anomaly detected",
			"card", card, "role", a.Role.String(),
			"active_ports", a.ActiveSeen, "expected_mode", a.ExpectedModeCount,
		)

		events = append(events, b.cardAnomalyEvent(card, a))
	}

	healthyEmitted := make(map[string]bool)

	for card := range b.anomalousLatch {
		mode, judged := evaluated[card]
		if !judged {
			continue // absent or indecisive group: hold the latch
		}

		if _, still := anomalies[card]; still {
			continue
		}

		delete(b.anomalousLatch, card)

		healthyEmitted[card] = true

		events = append(events, b.cardHealthyEvent(card, cardRole[card], cardActive[card], mode))
	}

	if baselineRun {
		for card, mode := range evaluated {
			if _, bad := anomalies[card]; bad || healthyEmitted[card] {
				continue
			}

			events = append(events, b.cardHealthyEvent(card, cardRole[card], cardActive[card], mode))
		}
	}

	return events
}

// releaseStaleFallbackLatches clears card-anomaly latches that are no longer
// the card key of their device. A device whose PCI address could not be read
// is latched under a fallback key: the device name before the fallback had
// its own form, or "pci-unknown/<device>" now. After a pod restart the device
// can get another key, so its old latch would never be judged again and its
// fault would never clear. The old latch clears when the device's current
// card is judged healthy or is exempt. While the current card is anomalous,
// its own latch holds the fault and the old latch waits.
func (b *baseStateCheck) releaseStaleFallbackLatches(
	agg pollAggregates, anomalies map[string]topology.CardAnomaly, evaluated map[string]int,
) []*pb.HealthEvent {
	deviceCard, liveCards := deviceCardsOf(agg)

	var events []*pb.HealthEvent

	for latched := range b.anomalousLatch {
		// A latch under a live card key is judged by the homogeneity pass,
		// even when a device happens to be named like that key.
		if liveCards[latched] {
			continue
		}

		device, ok := topology.UnresolvedCardDevice(latched)
		if !ok {
			device = latched // the fallback key before it had its own form
		}

		card, ok := deviceCard[device]
		if !ok || card == latched {
			continue
		}

		_, judged := evaluated[card]
		_, anomalous := anomalies[card]

		if !agg.managementCards[card] && (!judged || anomalous) {
			continue
		}

		delete(b.anomalousLatch, latched)

		slog.Info("Clearing card-anomaly latch: device has a new card key",
			"latched_card", latched, "device", device, "card", card,
			"linkLayer", b.strategy.linkLayer())

		events = append(events, checks.NewHealthEvent(
			b.nodeName, b.strategy.checkName(),
			fmt.Sprintf("Card %s of device %s is now tracked as card %s; clearing anomaly", latched, device, card),
			checks.DeviceEntities(latched),
			false, true, pb.RecommendedAction_NONE, b.processingStrategy,
		))
	}

	return events
}

// deviceCardsOf returns the card key of each current device, and the set of
// those keys.
func deviceCardsOf(agg pollAggregates) (map[string]string, map[string]bool) {
	deviceCard := make(map[string]string)
	liveCards := make(map[string]bool)

	for key, snap := range agg.currentPorts {
		if card, ok := agg.portCard[key]; ok {
			deviceCard[snap.Device] = card
			liveCards[card] = true
		}
	}

	return deviceCard, liveCards
}

// cardAnomalyEvent builds the FATAL card event for a card below its role
// group's decisive mode.
func (b *baseStateCheck) cardAnomalyEvent(card string, a topology.CardAnomaly) *pb.HealthEvent {
	return checks.NewHealthEvent(
		b.nodeName, b.strategy.checkName(),
		fmt.Sprintf("Card %s (%s) has %d active ports, expected %d (peer mode)",
			card, a.Role.String(), a.ActiveSeen, a.ExpectedModeCount),
		checks.DeviceEntities(card),
		true, false, pb.RecommendedAction_REPLACE_VM, b.processingStrategy,
	)
}

// deviceDisappearanceEvent builds the device-scoped FATAL for a device gone
// from sysfs.
func (b *baseStateCheck) deviceDisappearanceEvent(device string) *pb.HealthEvent {
	return checks.NewHealthEvent(
		b.nodeName, b.strategy.checkName(),
		b.strategy.formatDeviceDisappearance(device),
		checks.DeviceEntities(device),
		true, false, pb.RecommendedAction_REPLACE_VM, b.processingStrategy,
	)
}

// cardHealthyEvent builds the IsHealthy card event used for both latch
// recoveries and baseline runs. Like port recoveries, downstream
// consumers treat any healthy event as "clear the stale FATAL on this
// entity".
func (b *baseStateCheck) cardHealthyEvent(
	card string, role topology.Role, active, mode int,
) *pb.HealthEvent {
	slog.Info("Card homogeneity healthy",
		"card", card, "role", role.String(),
		"active_ports", active, "expected_mode", mode,
	)

	return checks.NewHealthEvent(
		b.nodeName, b.strategy.checkName(),
		fmt.Sprintf("Card %s (%s) healthy: %d active ports meet peer mode %d",
			card, role.String(), active, mode),
		checks.DeviceEntities(card),
		false, true, pb.RecommendedAction_NONE, b.processingStrategy,
	)
}

// detectDeviceDisappearance compares the current device set against the
// previous poll's set. Missing devices get a FATAL event with the NIC
// entity.
func (b *baseStateCheck) detectDeviceDisappearance(
	seenDevices map[string]bool,
	currentDevices map[string]bool,
	currentPorts map[string]portSnapshot,
) ([]*pb.HealthEvent, bool) {
	if b.previousDevices == nil {
		return nil, false
	}

	var events []*pb.HealthEvent

	heldMissingState := false

	for device := range b.previousDevices {
		if seenDevices[device] {
			delete(b.deviceMissCounts, device)
			continue
		}

		misses := b.deviceMissCounts[device] + 1
		if misses < deviceMissThreshold {
			heldMissingState = true
			b.deviceMissCounts[device] = misses
			currentDevices[device] = true

			for key, snap := range b.previousPorts {
				if snap.Device == device {
					currentPorts[key] = snap
				}
			}

			slog.Warn("Device absent from sysfs enumeration; holding last-known state",
				"device", device, "linkLayer", b.strategy.linkLayer(),
				"misses", misses, "threshold", deviceMissThreshold)

			continue
		}

		delete(b.deviceMissCounts, device)
		b.disappearedLatch[device] = true
		b.windowLatchedDisappearances[device] = true
		// Reported to the current Node now: the latch can predate this
		// report (an unhealthy reappearance keeps it), and its old UID
		// would make the re-assertion pass report it a second time.
		elsewhere := b.reportedElsewhere(deviceFault(device))
		b.book.nodeUIDs[deviceFault(device)] = b.pollNodeUID

		slog.Warn("Device disappeared from sysfs",
			"device", device, "linkLayer", b.strategy.linkLayer())

		metrics.StateCheckErrors.WithLabelValues(
			b.nodeName, b.strategy.checkName(), device, "",
		).Inc()

		events = append(events, forcePublishIf(b.deviceDisappearanceEvent(device), elsewhere))
	}

	return events, heldMissingState
}

// detectPortDisappearance handles the case where a device is still
// present but one of its ports is not. Ports on a disappeared device are
// skipped (they are covered by detectDeviceDisappearance).
func (b *baseStateCheck) detectPortDisappearance(
	currentDevices map[string]bool,
	currentPorts map[string]portSnapshot,
) []*pb.HealthEvent {
	if b.previousPorts == nil {
		return nil
	}

	var events []*pb.HealthEvent

	for key, prev := range b.previousPorts {
		if _, exists := currentPorts[key]; exists {
			continue
		}

		if !currentDevices[prev.Device] {
			continue
		}

		// Latch the disappearance so a healthy observation of the
		// reappeared port emits the matching recovery, and so a baseline
		// reconciliation can re-assert the FATAL while the port is still
		// missing.
		b.disappearedPortLatch[key] = statefile.DisappearedPortFlag{
			Device:           prev.Device,
			Port:             prev.Port,
			LinkLayer:        b.strategy.linkLayer(),
			ObservedThisBoot: true,
		}
		// As for devices: the latch can predate this report. The port's
		// state fault has the same entities in the platform connector.
		elsewhere := b.reportedElsewhere(portGoneFault(key), portStateFault(key))
		b.book.nodeUIDs[portGoneFault(key)] = b.pollNodeUID

		slog.Warn("Port disappeared from sysfs",
			"device", prev.Device, "port", prev.Port, "linkLayer", b.strategy.linkLayer())

		metrics.StateCheckErrors.WithLabelValues(
			b.nodeName, b.strategy.checkName(), prev.Device, discovery.PortEntityValue(prev.Port),
		).Inc()

		events = append(events, forcePublishIf(b.portEvent(
			prev.Device, prev.Port,
			b.strategy.formatPortDisappearance(prev.Device, prev.Port),
			true, false, pb.RecommendedAction_REPLACE_VM,
		), elsewhere))
	}

	return events
}

// persistState writes the current poll state for the given link layer to
// the shared state file. Failures are logged but never bubble up; per
// the design, persistence errors must not halt monitoring.
func (b *baseStateCheck) persistState(
	linkLayer string,
	currentDevices map[string]bool,
	currentPorts map[string]portSnapshot,
) {
	snapshots := b.portSnapshotsToSave(linkLayer, currentPorts)

	devices := make([]string, 0, len(currentDevices))
	for d := range currentDevices {
		devices = append(devices, d)
	}

	latch := make(map[string]statefile.AnomalousCardFlag, len(b.anomalousLatch))
	for card := range b.anomalousLatch {
		latch[card] = statefile.AnomalousCardFlag{
			LinkLayer:       linkLayer,
			ReportedNodeUID: b.book.nodeUIDs[cardFault(card)],
		}
	}

	portsChanged := b.state.UpdatePortStates(snapshots, devices, linkLayer)
	latchChanged := b.state.UpdateAnomalousCards(latch, linkLayer)

	disappeared := make(map[string]statefile.DisappearedDeviceFlag, len(b.disappearedLatch))
	for device := range b.disappearedLatch {
		disappeared[device] = statefile.DisappearedDeviceFlag{
			LinkLayer:        linkLayer,
			ObservedThisBoot: b.windowLatchedDisappearances[device],
			ReportedNodeUID:  b.book.nodeUIDs[deviceFault(device)],
		}
	}

	disappearedChanged := b.state.UpdateDisappearedDevices(disappeared, linkLayer)

	portLatchChanged := b.state.UpdateDisappearedPorts(b.portLatchToSave(), linkLayer)

	missesChanged := b.state.UpdateDeviceMissCounts(b.deviceMissCounts, linkLayer)

	b.saveState(linkLayer,
		portsChanged || latchChanged || disappearedChanged || portLatchChanged || missesChanged)
}

// portSnapshotsToSave converts the committed port snapshots to their
// persisted form, with the first-poll suppression times and the report book.
func (b *baseStateCheck) portSnapshotsToSave(
	linkLayer string, currentPorts map[string]portSnapshot,
) map[string]statefile.PortStateSnapshot {
	snapshots := make(map[string]statefile.PortStateSnapshot, len(currentPorts))

	for k, v := range currentPorts {
		fatal, reported := b.book.ports[k]

		snap := statefile.PortStateSnapshot{
			Device:            v.Device,
			Port:              v.Port,
			State:             v.State,
			PhysicalState:     v.PhysicalState,
			LinkLayer:         linkLayer,
			SuppressedSince:   b.suppressedSince[k],
			ReportedUnhealthy: reported,
			ReportedFatal:     fatal,
		}

		if reported {
			snap.ReportedNodeUID = b.book.nodeUIDs[portStateFault(k)]
		}

		snapshots[k] = snap
	}

	return snapshots
}

// portLatchToSave returns the port-disappearance latch with the Node UID
// each entry was reported to.
func (b *baseStateCheck) portLatchToSave() map[string]statefile.DisappearedPortFlag {
	portLatch := make(map[string]statefile.DisappearedPortFlag, len(b.disappearedPortLatch))

	for key, flag := range b.disappearedPortLatch {
		flag.ReportedNodeUID = b.book.nodeUIDs[portGoneFault(key)]
		portLatch[key] = flag
	}

	return portLatch
}

// saveState writes the shared state file when something changed or when
// a previous Save failed. saveFailed keeps a failed Save retrying on
// subsequent polls: the in-memory manager already carries the update, so
// the change flags stay false on an unchanged next poll and the on-disk
// state would otherwise remain stale until an unrelated change or a
// restart.
func (b *baseStateCheck) saveState(linkLayer string, changed bool) {
	if !changed && !b.saveFailed {
		return
	}

	if err := b.state.Save(); err != nil {
		b.saveFailed = true

		slog.Warn("Failed to persist state to disk",
			"linkLayer", linkLayer, "path", b.state.Path(), "error", err)

		return
	}

	b.saveFailed = false
}
