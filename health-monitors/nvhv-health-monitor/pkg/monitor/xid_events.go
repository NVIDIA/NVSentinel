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
	"slices"
	"strconv"
	"strings"

	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	pb "github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/health-monitors/nvhv-health-monitor/pkg/gpumetadata"
	"github.com/nvidia/nvsentinel/health-monitors/nvhv-health-monitor/pkg/gpureset"
	"github.com/nvidia/nvsentinel/health-monitors/nvhv-health-monitor/pkg/metrics"
	"github.com/nvidia/nvsentinel/health-monitors/nvhv-health-monitor/pkg/verdict"
)

const (
	// XidCheckName is shared by all Xid events, so one node condition holds
	// every Xid fault.
	XidCheckName = CheckNamePrefix + "XIDError"

	xidComponentClass = "GPU"

	// xid154CheckID is Xid 154 (recovery action changed). Its result describes
	// only the last line, so each line is mapped by its own recovery action.
	xid154CheckID = "gpu_xid_154"

	observedPCI = "pci_address"

	resetFailureErrorCode = "GPU_RESET_FAILURE"
	resetFailureMessage   = "GPU reset failed, proceeding with a node reboot"
	resetSuccessMessage   = "GPU reset succeeded"

	metadataChassisSerial = "chassis_serial"
)

type gpuIdentity struct {
	pci, uuid string
	// resettable: the metadata file has the GPU, so a reset line (UUID only)
	// can be tied back to its faults.
	resettable bool
}

type placedEvent struct {
	position int64
	event    *pb.HealthEvent
}

// xidEvents returns the events of the Xid results in line order, so Xid 154
// back to None clears only faults logged before it. Positions are shared across
// checks and GPUs.
func (m *Monitor) xidEvents(results []verdict.Result) []*pb.HealthEvent {
	var placed []placedEvent

	for _, r := range results {
		if r.Category == verdict.CategoryXid {
			placed = append(placed, m.placedEvents(r)...)
		}
	}

	slices.SortStableFunc(placed, func(a, b placedEvent) int { return cmp.Compare(a.position, b.position) })

	out := make([]*pb.HealthEvent, 0, len(placed))
	for _, p := range placed {
		out = append(out, p.event)
	}

	return out
}

// countXIDs adds the XID events that were not rejected to the counter. It runs
// after the whole window is delivered, so a publish that is retried does not
// count twice. A healthy event has no error code, so its error_code label is empty.
func (m *Monitor) countXIDs(events, rejected []*pb.HealthEvent) {
	for _, e := range events {
		if slices.Contains(rejected, e) {
			continue
		}

		code := ""
		if codes := e.GetErrorCode(); len(codes) > 0 {
			code = codes[0]
		}

		metrics.XIDEvents.WithLabelValues(m.cfg.NodeName, code, entityValue(e, entityGPUUUID),
			strconv.FormatBool(e.GetIsFatal()), strconv.FormatBool(e.GetIsHealthy()),
			e.GetProcessingStrategy().String()).Inc()
	}
}

func (m *Monitor) xidFaultEvent(r verdict.Result, e verdict.XidEvent) *pb.HealthEvent {
	gpu := m.xidGPU(r, e)
	critical := r.Severity == verdict.Critical

	action := pb.RecommendedAction_NONE
	if critical {
		action = xidAction(r.RemediationActions, gpu.resettable)
	}

	units := unitEntities(e)
	event := m.xidEvent(append(gpuEntities(gpu.pci, gpu.uuid), units...), e.Message, xidErrorCode(e),
		critical, action)

	if len(units) > 0 {
		// Kubernetes mode (ADR-067) leaves the entity types that detailEntities
		// lists out of the identity of the fault. So the recovery event of the
		// GPU also clears the fault in that mode.
		if event.Metadata == nil {
			event.Metadata = map[string]string{}
		}

		event.Metadata[model.MetadataDetailEntities] = "GPC,TPC,SM"
	}

	return event
}

// xidAction maps the first remediation step. A GPU reset is asked for only
// when its success can clear the fault; otherwise the node is rebooted.
func xidAction(steps []string, resettable bool) pb.RecommendedAction {
	if len(steps) == 0 {
		return pb.RecommendedAction_CONTACT_SUPPORT
	}

	switch steps[0] {
	case "reset_gpu":
		return resetOrReboot(resettable)
	case "restart_os":
		return pb.RecommendedAction_RESTART_VM
	default:
		return pb.RecommendedAction_CONTACT_SUPPORT
	}
}

func resetOrReboot(resettable bool) pb.RecommendedAction {
	if resettable {
		return pb.RecommendedAction_COMPONENT_RESET
	}

	return pb.RecommendedAction_RESTART_VM
}

// xidErrorCode adds the NVLink5 sub-component for Xid 144-150, e.g. 149.NETIR.
func xidErrorCode(e verdict.XidEvent) string {
	code := strconv.FormatInt(e.XidCode, 10)
	if e.NVLink5 != nil && e.NVLink5.SubComponent != "" {
		code += "." + e.NVLink5.SubComponent
	}

	return code
}

// Xid 154 recovery action codes, as the driver numbers them.
const (
	recoveryNone          = 0x0
	recoveryGPUReset      = 0x1
	recoveryOSReboot      = 0x2
	recoveryDrainP2P      = 0x3
	recoveryDrainAndReset = 0x4
	recoveryBusReset      = 0x6
	recoverySystemReboot  = 0x7
)

// placedEvents returns the events of one Xid result, each with the position of
// its line.
func (m *Monitor) placedEvents(r verdict.Result) []placedEvent {
	if r.Skipped {
		return nil
	}

	if r.XidEventsErr != nil {
		metrics.XidProcessingErrors.WithLabelValues(m.cfg.NodeName, metrics.ReasonEventsUnreadable).Inc()
		slog.Error("Read the events of an Xid result; it sends no event", "check", r.CheckID, "error", r.XidEventsErr)

		return nil
	}

	if r.CheckID == xid154CheckID {
		return m.recoveryPlacedEvents(r)
	}

	if r.Severity != verdict.Critical && r.Severity != verdict.Warning {
		return nil // INFO and PASS say nothing about a GPU's health
	}

	if len(r.XidEvents) == 0 {
		metrics.XidProcessingErrors.WithLabelValues(m.cfg.NodeName, metrics.ReasonInsufficientData).Inc()
		slog.Error("Xid result lists no events; it sends no event", "check", r.CheckID, "severity", r.Severity)

		return nil
	}

	placed := make([]placedEvent, 0, len(r.XidEvents))
	for _, e := range r.XidEvents {
		placed = append(placed, placedEvent{e.Position(), m.xidFaultEvent(r, e)})
	}

	return placed
}

// recoveryPlacedEvents returns the event of each Xid 154 line, with the
// position of its line.
func (m *Monitor) recoveryPlacedEvents(r verdict.Result) []placedEvent {
	placed := make([]placedEvent, 0, len(r.XidEvents))
	for _, e := range r.XidEvents {
		placed = append(placed, placedEvent{e.Position(), m.recoveryActionEvent(r, m.xidGPU(r, e), e)})
	}

	return placed
}

// recoveryActionEvent is the fault of an Xid 154 line, or a HEALTHY event for
// the GPU when the line goes back to None. A code the monitor doesn't know asks
// for support when the result is CRITICAL.
func (m *Monitor) recoveryActionEvent(r verdict.Result, gpu gpuIdentity, e verdict.XidEvent) *pb.HealthEvent {
	entities := gpuEntities(gpu.pci, gpu.uuid)

	code, ok := uint64(0), false

	if e.RecoveryAction != nil {
		hex := strings.TrimPrefix(strings.ToLower(e.RecoveryAction.ToCode), "0x")
		v, err := strconv.ParseUint(hex, 16, 32)
		code, ok = v, err == nil
	}

	if !ok {
		return m.xidEvent(entities, e.Message, xidErrorCode(e), false, pb.RecommendedAction_NONE)
	}

	switch code {
	case recoveryNone:
		return m.xidHealthyEvent(entities, e.Message)
	case recoveryOSReboot, recoveryBusReset, recoverySystemReboot:
		return m.xidEvent(entities, e.Message, xidErrorCode(e), true, pb.RecommendedAction_RESTART_VM)
	case recoveryGPUReset, recoveryDrainAndReset:
		return m.xidEvent(entities, e.Message, xidErrorCode(e), true, resetOrReboot(gpu.resettable))
	case recoveryDrainP2P:
		// NVSentinel cannot stop P2P traffic.
		return m.xidEvent(entities, e.Message, xidErrorCode(e), true, pb.RecommendedAction_CONTACT_SUPPORT)
	default:
		if r.Severity == verdict.Critical {
			return m.xidEvent(entities, e.Message, xidErrorCode(e), true, pb.RecommendedAction_CONTACT_SUPPORT)
		}

		return m.xidEvent(entities, e.Message, xidErrorCode(e), false, pb.RecommendedAction_NONE)
	}
}

// resetEvents clears a GPU's Xid faults on a successful reset and asks for a
// reboot on a failed one. Without the GPU's PCI address (faults name it) a
// success is dropped; a failure still names the UUID.
func (m *Monitor) resetEvents(resets []gpureset.Reset) []*pb.HealthEvent {
	var out []*pb.HealthEvent

	for _, r := range resets {
		gpu, ok := m.cfg.Xid.Metadata.ByUUID(r.UUID)
		if !ok || gpu.PCI == "" {
			metrics.XidProcessingErrors.WithLabelValues(m.cfg.NodeName, metrics.ReasonResetGPUUnknown).Inc()
			slog.Error("Reset GPU is not in the GPU metadata file", "uuid", r.UUID, "success", r.Success)

			if r.Success {
				continue
			}
		}

		if r.Success {
			out = append(out, m.xidHealthyEvent(gpuEntities(gpu.PCI, r.UUID), resetSuccessMessage))
		} else {
			out = append(out, m.xidEvent(gpuEntities(gpu.PCI, r.UUID), resetFailureMessage, resetFailureErrorCode,
				true, pb.RecommendedAction_RESTART_VM))
		}
	}

	return out
}

// xidGPU takes the UUID from NVHV, or from the metadata file if NVHV lacks it.
func (m *Monitor) xidGPU(r verdict.Result, e verdict.XidEvent) gpuIdentity {
	pci := cmp.Or(e.PCIAddress, r.ObservedStrings[observedPCI])
	g := gpuIdentity{pci: gpumetadata.NormalizePCI(pci), uuid: r.ObservedStrings[observedGPU]}

	if g.pci != "" {
		if gpu, ok := m.cfg.Xid.Metadata.ByPCI(g.pci); ok && gpu.UUID != "" {
			g.uuid = cmp.Or(g.uuid, gpu.UUID)
			g.resettable = g.uuid == gpu.UUID
		}
	}

	return g
}

// unitEntities names the GPC, TPC and SM of an Xid 13 line. A recovery event
// that names only the GPU still clears the fault: it clears every fault that
// has all of its entities.
func unitEntities(e verdict.XidEvent) []*pb.Entity {
	var out []*pb.Entity

	for _, u := range []struct {
		kind  string
		value *int64
	}{{"GPC", e.GPC}, {"TPC", e.TPC}, {"SM", e.SM}} {
		if u.value != nil {
			out = append(out, &pb.Entity{EntityType: u.kind, EntityValue: strconv.FormatInt(*u.value, 10)})
		}
	}

	return out
}

// entityValue is the value of the event's first entity of a type, or "".
func entityValue(e *pb.HealthEvent, entityType string) string {
	for _, ent := range e.GetEntitiesImpacted() {
		if ent.GetEntityType() == entityType {
			return ent.GetEntityValue()
		}
	}

	return ""
}

func gpuEntities(pci, uuid string) []*pb.Entity {
	var out []*pb.Entity

	if pci != "" {
		out = append(out, &pb.Entity{EntityType: entityPCI, EntityValue: pci})
	}

	if uuid != "" {
		out = append(out, &pb.Entity{EntityType: entityGPUUUID, EntityValue: uuid})
	}

	return out
}

func (m *Monitor) xidEvent(
	entities []*pb.Entity, message, errorCode string, fatal bool, action pb.RecommendedAction,
) *pb.HealthEvent {
	e := m.newXidEvent(entities, message)
	e.ErrorCode = []string{errorCode}
	e.IsFatal = fatal
	e.RecommendedAction = action

	return e
}

// xidHealthyEvent has no error code, so it clears every Xid fault of its
// entities, or of the node when it has none.
func (m *Monitor) xidHealthyEvent(entities []*pb.Entity, message string) *pb.HealthEvent {
	e := m.newXidEvent(entities, message)
	e.IsHealthy = true
	e.RecommendedAction = pb.RecommendedAction_NONE

	return e
}

func (m *Monitor) newXidEvent(entities []*pb.Entity, message string) *pb.HealthEvent {
	e := &pb.HealthEvent{
		Version:            1,
		Agent:              m.cfg.Agent,
		NodeName:           m.cfg.NodeName,
		ComponentClass:     xidComponentClass,
		CheckName:          XidCheckName,
		Message:            message,
		EntitiesImpacted:   entities,
		GeneratedTimestamp: timestamppb.New(m.cfg.Now()),
		ProcessingStrategy: m.cfg.Xid.ProcessingStrategy,
	}

	if serial := m.cfg.Xid.Metadata.ChassisSerial(); serial != "" {
		e.Metadata = map[string]string{metadataChassisSerial: serial}
	}

	return e
}
