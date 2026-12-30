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

package state

import (
	"log/slog"
	"maps"

	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	pb "github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/health-monitors/nic-health-monitor/pkg/checks"
	"github.com/nvidia/nvsentinel/health-monitors/nic-health-monitor/pkg/statefile"
	"github.com/nvidia/nvsentinel/health-monitors/nic-health-monitor/pkg/topology"
)

// reportBook records the faults a state check has reported that are still
// outstanding downstream, and the UID of the Node object each was last
// delivered to.
//
// Within one boot the check reports a fault once and stays silent while it
// persists: the condition is held by the Node. When the Node object is
// deleted and re-registered while the host keeps running, the new Node has
// none of those conditions, the boot ID is unchanged, and nothing else would
// report them again. A Node UID different from the one a fault was reported
// under is that signal: the fault is reported again, once, if the current
// poll still confirms it. Same-boot pod restarts keep the UID and stay
// silent, so a node an operator uncordoned is not quarantined again by a
// monitor restart.
type reportBook struct {
	// ports maps a port key to the severity (IsFatal) of the last unhealthy
	// state event reported for the port. A port whose last event was healthy,
	// or that was never reported, is absent.
	ports map[string]bool

	// nodeUIDs maps a fault key to the UID of the Node the fault was last
	// reported to. "" means the UID was not known at the time; the first
	// poll that knows it adopts it without reporting (the fault was delivered
	// to whichever Node existed, and the state file cannot tell whether that
	// was the current one). A live fault missing from the map was reported by
	// the poll being prepared and is stamped by settleReportBook.
	nodeUIDs map[string]string
}

func newReportBook() reportBook {
	return reportBook{ports: make(map[string]bool), nodeUIDs: make(map[string]string)}
}

func (r reportBook) clone() reportBook {
	return reportBook{ports: maps.Clone(r.ports), nodeUIDs: maps.Clone(r.nodeUIDs)}
}

// Fault keys of the reportBook, one namespace per kind of outstanding fault.
func cardFault(card string) string     { return "card/" + card }
func deviceFault(device string) string { return "device/" + device }
func portGoneFault(key string) string  { return "port-gone/" + key }
func portStateFault(key string) string { return "port/" + key }

// The monitor finds the checks that take a NodeUIDSource through
// checks.NodeUIDTracker, so a check that stops implementing it fails the
// build here instead of silently losing the re-report.
var (
	_ checks.NodeUIDTracker = (*InfiniBandStateCheck)(nil)
	_ checks.NodeUIDTracker = (*EthernetStateCheck)(nil)
	_ checks.NodeUIDTracker = (*InfiniBandCharDeviceCheck)(nil)
)

// SetNodeUIDSource sets where the check reads the current Node UID. Without
// a source, or while it returns "", outstanding faults are never reported again.
func (b *baseStateCheck) SetNodeUIDSource(src checks.NodeUIDSource) {
	b.nodeUIDs = src
}

// beginReportBook stages a candidate copy of the report book for Prepare and
// reads the Node UID the poll reports under. It returns the committed book,
// which Prepare restores after staging the candidate in the pending commit.
func (b *baseStateCheck) beginReportBook() reportBook {
	committed := b.book
	b.book = committed.clone()

	b.pollNodeUID = ""
	if b.nodeUIDs != nil {
		b.pollNodeUID = b.nodeUIDs.NodeUID()
	}

	return committed
}

// recordPortReport notes that this poll reports the port unhealthy. It
// returns whether the port's state or disappearance was last reported to
// another Node, in which case the event needs forcePublish: the platform
// connector keys both by the port's entities, so a copy that still holds
// the old fault would take the event as a repeat.
func (b *baseStateCheck) recordPortReport(key string, fatal bool) bool {
	elsewhere := b.reportedElsewhere(portStateFault(key), portGoneFault(key))

	b.book.ports[key] = fatal
	b.book.nodeUIDs[portStateFault(key)] = b.pollNodeUID

	return elsewhere
}

// reportedElsewhere reports whether any of the faults was last reported to
// a Node other than the current one. Unlike staleReport it adopts nothing:
// the caller is about to record the fault under the current UID.
func (b *baseStateCheck) reportedElsewhere(faults ...string) bool {
	if b.pollNodeUID == "" {
		return false
	}

	for _, fault := range faults {
		if uid := b.book.nodeUIDs[fault]; uid != "" && uid != b.pollNodeUID {
			return true
		}
	}

	return false
}

// forgetPortReport notes that this poll reports the port healthy.
func (b *baseStateCheck) forgetPortReport(key string) {
	delete(b.book.ports, key)
	delete(b.book.nodeUIDs, portStateFault(key))
}

// staleReport reports whether the fault was last reported to a Node other
// than the current one. A fault reported by this poll is not stale, and a
// fault reported while the UID was unknown adopts the current UID.
func (b *baseStateCheck) staleReport(fault string) bool {
	uid, ok := b.book.nodeUIDs[fault]
	if !ok || uid == b.pollNodeUID {
		return false
	}

	if uid == "" {
		b.book.nodeUIDs[fault] = b.pollNodeUID

		return false
	}

	return true
}

// reassertOutstanding reports again, once, every outstanding fault that was
// last delivered to a different Node object and that this poll still
// confirms. Each fault is confirmed on its own: one the poll cannot confirm
// (device unreadable, card not evaluated, discovery uncertain) keeps its old
// UID and is retried on later polls, and does not hold back the others. A
// fault that cleared is not here: its recovery event already went out
// through the usual paths. No check-scoped clear is emitted, so nothing held
// downstream is released in between.
//
// The poll that runs the baseline reconciliation does not call it: that poll
// clears and re-asserts everything anyway. A baseline that is owed but
// cannot run yet, because a device is unreadable, does not stop it. Such a
// poll re-reports only what the baseline would re-assert: a disappearance
// latch carried over from a previous boot is not reported again, because
// the baseline drops it.
func (b *baseStateCheck) reassertOutstanding(
	agg pollAggregates, anomalousCards map[string]topology.CardAnomaly,
) []*pb.HealthEvent {
	if b.pollNodeUID == "" {
		return nil
	}

	events := b.reassertCards(anomalousCards)
	events = append(events, b.reassertDisappearedDevices(agg)...)
	events = append(events, b.reassertDisappearedPorts(agg)...)

	return append(events, b.reassertPortStates(agg)...)
}

// reassertCards re-reports latched cards the homogeneity vote still finds
// below mode. anomalousCards is nil when the vote did not run this poll, and
// a card that is no longer anomalous has already been unlatched.
func (b *baseStateCheck) reassertCards(anomalousCards map[string]topology.CardAnomaly) []*pb.HealthEvent {
	var events []*pb.HealthEvent

	for card := range b.anomalousLatch {
		if !b.staleReport(cardFault(card)) {
			continue
		}

		a, still := anomalousCards[card]
		if !still {
			continue
		}

		b.logReassert("card anomaly", "card", card)
		events = append(events, forcePublish(b.cardAnomalyEvent(card, a)))
		b.book.nodeUIDs[cardFault(card)] = b.pollNodeUID
	}

	return events
}

// reassertDisappearedDevices re-reports latched devices still absent from a
// complete enumeration. A device that was present and is now missing for
// fewer than deviceMissThreshold polls is held in currentDevices and waits:
// ordinary detection reports it when the threshold is reached. A device
// that is enumerated again, readable or not, is not absent, so it waits too.
// A latch from a previous boot is skipped: device names can change across a
// reboot, so its absence from this boot's enumeration is no evidence.
func (b *baseStateCheck) reassertDisappearedDevices(agg pollAggregates) []*pb.HealthEvent {
	var events []*pb.HealthEvent

	for device := range b.disappearedLatch {
		if !b.windowLatchedDisappearances[device] {
			continue
		}

		if !b.staleReport(deviceFault(device)) || agg.currentDevices[device] || agg.seenDevices[device] {
			continue
		}

		b.logReassert("device disappearance", "device", device)
		events = append(events, forcePublish(b.deviceDisappearanceEvent(device)))
		b.book.nodeUIDs[deviceFault(device)] = b.pollNodeUID
	}

	return events
}

// reassertDisappearedPorts re-reports latched ports still missing from a
// device that was read in full this poll. Like a device latch, a port latch
// from a previous boot is skipped.
func (b *baseStateCheck) reassertDisappearedPorts(agg pollAggregates) []*pb.HealthEvent {
	var events []*pb.HealthEvent

	for key, flag := range b.disappearedPortLatch {
		if !flag.ObservedThisBoot {
			continue
		}

		if !b.staleReport(portGoneFault(key)) || !readThisPoll(agg, flag.Device) || !agg.currentDevices[flag.Device] {
			continue
		}

		if _, present := agg.currentPorts[key]; present {
			continue
		}

		b.logReassert("port disappearance", "device", flag.Device, "port", flag.Port)
		events = append(events, forcePublish(b.portEvent(
			flag.Device, flag.Port,
			b.strategy.formatPortDisappearance(flag.Device, flag.Port),
			true, false, pb.RecommendedAction_REPLACE_VM,
		)))
		b.book.nodeUIDs[portGoneFault(key)] = b.pollNodeUID
	}

	return events
}

// reassertPortStates re-reports ports read unhealthy this poll whose last
// event was unhealthy, with the severity they were reported with. A port
// whose current state the check would not report with that severity, such
// as a port reported DOWN that is now INIT or ARMED, waits.
func (b *baseStateCheck) reassertPortStates(agg pollAggregates) []*pb.HealthEvent {
	var events []*pb.HealthEvent

	for key, fatal := range b.book.ports {
		if !b.staleReport(portStateFault(key)) {
			continue
		}

		current, ok := agg.currentPorts[key]
		if !ok || portIsHealthy(current) || !readThisPoll(agg, current.Device) ||
			!b.strategy.confirmsOutstandingPort(current, fatal) {
			continue
		}

		b.logReassert("port state", "device", current.Device, "port", current.Port,
			"state", current.State, "physState", current.PhysicalState, "fatal", fatal)
		events = append(events, forcePublish(b.strategy.outstandingPortEvent(current, fatal)))
		b.recordPortReport(key, fatal)
	}

	return events
}

// forcePublishIf marks evt with forcePublish when the fault it reports was
// last reported to another Node: an ordinary detection of such a fault meets
// the same repeat handling as a re-report.
func forcePublishIf(evt *pb.HealthEvent, reportedElsewhere bool) *pb.HealthEvent {
	if reportedElsewhere {
		return forcePublish(evt)
	}

	return evt
}

// forcePublish marks a re-report so that, in Kubernetes mode, the platform
// connector writes it even when its copy of the NodeHealth object already
// holds the fault. Unmarked, such a repeat writes nothing, and while the copy
// is less than a minute old the connector accepts it without reading the
// Node, so a monitor pod that outlives the Node replacement could have its
// re-report acknowledged and never written. A write reads the Node first and
// is refused while the object still belongs to the replaced Node. The
// deployment platform connector returns that error, so the staged UID is
// discarded and the next poll reports the fault again. The DaemonSet has
// already acknowledged the event when it queued it: it retries the write for
// its retry window and then drops it, and the fault is reported again only
// at its next reported change, the next reboot baseline or the next UID
// change. The connector writes a fault with the key once on each monitor
// connection, and checks the Node before it accepts a later repeat with the
// key. In database mode no component acts on it.
func forcePublish(evt *pb.HealthEvent) *pb.HealthEvent {
	if evt == nil {
		return nil
	}

	if evt.Metadata == nil {
		evt.Metadata = map[string]string{}
	}

	evt.Metadata[model.MetadataForcePublish] = "true"

	return evt
}

// readThisPoll reports whether the device was enumerated and read this poll,
// as opposed to absent, held through a miss, or retained while unreadable.
func readThisPoll(agg pollAggregates, device string) bool {
	_, unreadable := agg.unreadable[device]

	return agg.seenDevices[device] && !unreadable
}

// seedReportedPorts loads the ports whose last persisted event was unhealthy.
func (b *baseStateCheck) seedReportedPorts(persisted map[string]statefile.PortStateSnapshot) {
	for k, v := range persisted {
		if v.ReportedUnhealthy {
			b.book.ports[k] = v.ReportedFatal
			b.book.nodeUIDs[portStateFault(k)] = v.ReportedNodeUID
		}
	}
}

func (b *baseStateCheck) logReassert(kind string, attrs ...any) {
	slog.Warn("Re-reporting outstanding fault: it was reported to a Node object that no longer exists",
		append([]any{"check", b.strategy.checkName(), "fault", kind, "node_uid", b.pollNodeUID}, attrs...)...)
}

// settleReportBook drops entries for faults that are no longer outstanding
// and stamps faults first reported by this poll with its Node UID.
func (b *baseStateCheck) settleReportBook(currentPorts map[string]portSnapshot) {
	live := make(map[string]bool, len(b.book.nodeUIDs))

	for card := range b.anomalousLatch {
		live[cardFault(card)] = true
	}

	for device := range b.disappearedLatch {
		live[deviceFault(device)] = true
	}

	for key := range b.disappearedPortLatch {
		live[portGoneFault(key)] = true
	}

	for key := range b.book.ports {
		if _, present := currentPorts[key]; !present {
			// Gone from discovery: a disappearance latch tracks it now, and
			// a port that comes back unhealthy is reported as first-seen.
			delete(b.book.ports, key)

			continue
		}

		live[portStateFault(key)] = true
	}

	for fault := range b.book.nodeUIDs {
		if !live[fault] {
			delete(b.book.nodeUIDs, fault)
		}
	}

	for fault := range live {
		if _, ok := b.book.nodeUIDs[fault]; !ok {
			b.book.nodeUIDs[fault] = b.pollNodeUID
		}
	}
}
