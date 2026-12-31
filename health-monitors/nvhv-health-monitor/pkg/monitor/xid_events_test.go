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
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	pb "github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/health-monitors/nvhv-health-monitor/pkg/gpumetadata"
	"github.com/nvidia/nvsentinel/health-monitors/nvhv-health-monitor/pkg/gpureset"
	"github.com/nvidia/nvsentinel/health-monitors/nvhv-health-monitor/pkg/metrics"
	"github.com/nvidia/nvsentinel/health-monitors/nvhv-health-monitor/pkg/statefile"
	"github.com/nvidia/nvsentinel/health-monitors/nvhv-health-monitor/pkg/verdict"
)

const (
	gpu1 = "GPU-1"
	pci1 = "0000:1b:00.0" // NVHV writes 0000:1b:00; the .0 tests normalization
	bus1 = "0000:1b:00"   // as events name it
)

// xidLine is an Xid line of GPU 1 at a scan position.
func xidLine(code, sequence int64) verdict.XidEvent {
	return verdict.XidEvent{
		XidCode: code, Message: "NVRM: Xid (PCI:0000:1b:00): " + strconv.FormatInt(code, 10), PCIAddress: pci1,
		Sequence: sequence,
	}
}

// recoveryLine is an Xid 154 line of GPU 1 changing the recovery action.
func recoveryLine(to string, sequence int64) verdict.XidEvent {
	e := xidLine(154, sequence)
	e.RecoveryAction = &verdict.RecoveryAction{ToCode: to}

	return e
}

// xidResult is a result of an Xid check of GPU 1, as NVHV gives it.
func xidResult(id string, sev verdict.Severity, events ...verdict.XidEvent) verdict.Result {
	r := verdict.Result{
		CheckID:         id,
		Severity:        sev,
		Category:        verdict.CategoryXid,
		ObservedStrings: map[string]string{"gpu_id": gpu1, "pci_address": pci1},
		XidEvents:       events,
	}

	switch sev {
	case verdict.Critical:
		r.OperationalState, r.RemediationActions = "drain", []string{"reset_gpu", "service_required"}
	case verdict.Warning:
		r.OperationalState, r.RemediationActions = "monitor", []string{"restart_app"}
	}

	return r
}

// pollXid runs one poll that reads a new 15 s window.
func (h *harness) pollXid(results ...verdict.Result) {
	h.now = h.now.Add(15 * time.Second)
	h.poll(results...)
}

func (h *harness) events() []*pb.HealthEvent {
	var out []*pb.HealthEvent
	for _, b := range h.batches {
		out = append(out, b...)
	}

	return out
}

// summary is an event as "<errorCode or HEALTHY> <action>".
func summary(e *pb.HealthEvent) string {
	if e.IsHealthy {
		return "HEALTHY"
	}

	return e.ErrorCode[0] + " " + e.RecommendedAction.String()
}

func summaries(events []*pb.HealthEvent) []string {
	out := make([]string, 0, len(events))
	for _, e := range events {
		out = append(out, summary(e))
	}

	return out
}

func TestXidEventFields(t *testing.T) {
	h := newHarness()
	h.serial = "chassis-1"
	h.m.cfg.Xid.ProcessingStrategy = pb.ProcessingStrategy_EXECUTE_REMEDIATION

	h.pollXid(xidResult("gpu_xid_48", verdict.Critical, xidLine(48, 1)))

	require.Len(t, h.events(), 1)
	e := h.events()[0]
	assert.Equal(t, "nvhv-health-monitor", e.Agent)
	assert.Equal(t, "node-1", e.NodeName)
	assert.Equal(t, "NVHVXIDError", e.CheckName)
	assert.Equal(t, "GPU", e.ComponentClass)
	assert.Equal(t, []string{"48"}, e.ErrorCode)
	assert.Equal(t, "NVRM: Xid (PCI:0000:1b:00): 48", e.Message)
	assert.True(t, e.IsFatal)
	assert.False(t, e.IsHealthy)
	assert.Equal(t, pb.RecommendedAction_COMPONENT_RESET, e.RecommendedAction)
	assert.Equal(t, []*pb.Entity{
		{EntityType: "PCI", EntityValue: bus1},
		{EntityType: "GPU_UUID", EntityValue: gpu1},
	}, e.EntitiesImpacted)
	assert.Equal(t, pb.ProcessingStrategy_EXECUTE_REMEDIATION, e.ProcessingStrategy)
	assert.Equal(t, map[string]string{"chassis_serial": "chassis-1"}, e.Metadata)
	assert.NotNil(t, e.GeneratedTimestamp)
}

func TestXidAction(t *testing.T) {
	for name, tc := range map[string]struct {
		sev        verdict.Severity
		steps      []string
		inMetadata bool
		want       pb.RecommendedAction
		fatal      bool
	}{
		"reset_gpu": {verdict.Critical, []string{"reset_gpu", "service_required"}, true, pb.RecommendedAction_COMPONENT_RESET, true},
		"reset_gpu, GPU not in the metadata file": {verdict.Critical, []string{"reset_gpu"}, false, pb.RecommendedAction_RESTART_VM, true},
		"restart_os":          {verdict.Critical, []string{"restart_os"}, true, pb.RecommendedAction_RESTART_VM, true},
		"stop_p2p_traffic":    {verdict.Critical, []string{"stop_p2p_traffic"}, true, pb.RecommendedAction_CONTACT_SUPPORT, true},
		"a newer step":        {verdict.Critical, []string{"replace_board"}, true, pb.RecommendedAction_CONTACT_SUPPORT, true},
		"no step":             {verdict.Critical, nil, true, pb.RecommendedAction_CONTACT_SUPPORT, true},
		"WARNING with a step": {verdict.Warning, []string{"restart_app"}, true, pb.RecommendedAction_NONE, false},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness()
			r := xidResult("gpu_xid_x", tc.sev, xidLine(13, 1))
			r.RemediationActions = tc.steps

			// NVHV still names the GPU, but a reset cannot be tied to the fault.
			if !tc.inMetadata {
				h.gpus = nil
			}

			h.pollXid(r)

			require.Len(t, h.events(), 1)
			assert.Equal(t, tc.want, h.events()[0].RecommendedAction)
			assert.Equal(t, tc.fatal, h.events()[0].IsFatal)
		})
	}
}

func TestXidInfoAndPassSendNothing(t *testing.T) {
	h := newHarness()
	h.pollXid(xidResult("gpu_xid_x", verdict.Info, xidLine(13, 1)), xidPass)

	assert.Empty(t, h.batches, "a PASS only means no new line, not that the GPU recovered")
}

func TestXidGPUFromTheMetadataFile(t *testing.T) {
	h := newHarness()
	h.gpus = []gpumetadata.GPU{{UUID: "GPU-meta", PCI: bus1}}

	r := xidResult("gpu_xid_48", verdict.Critical, xidLine(48, 1))
	r.ObservedStrings["gpu_id"] = ""
	h.pollXid(r)

	e := h.events()[0]
	assert.Contains(t, e.EntitiesImpacted, &pb.Entity{EntityType: "GPU_UUID", EntityValue: "GPU-meta"})
	assert.Equal(t, pb.RecommendedAction_COMPONENT_RESET, e.RecommendedAction)
}

func TestXid13Entities(t *testing.T) {
	h := newHarness()

	xid13 := xidLine(13, 1)
	xid13.GPC, xid13.TPC, xid13.SM = new(int64(0)), new(int64(1)), new(int64(2))

	h.pollXid(xidResult("gpu_xid_13", verdict.Warning, xid13))

	events := h.events()
	require.Len(t, events, 1)
	assert.Equal(t, []*pb.Entity{
		{EntityType: "PCI", EntityValue: bus1},
		{EntityType: "GPU_UUID", EntityValue: gpu1},
		{EntityType: "GPC", EntityValue: "0"},
		{EntityType: "TPC", EntityValue: "1"},
		{EntityType: "SM", EntityValue: "2"},
	}, events[0].EntitiesImpacted)
	assert.Equal(t, map[string]string{model.MetadataDetailEntities: "GPC,TPC,SM"}, events[0].Metadata)
}

// nvlinkLine is an Xid 149 line of GPU 1.
func nvlinkLine(sequence int64) verdict.XidEvent {
	e := xidLine(149, sequence)
	e.NVLink5 = &verdict.NVLink5Detail{SubComponent: "NETIR_LINK_EVT"}

	return e
}

// NVHV resolves each Xid 144-150 line through NVIDIA's decode table, but its
// events do not say which line resolved to the reset. So every line of a
// CRITICAL result is fatal, even one logged after an Xid 154 back to None.
func TestNVLinkLinesFollowTheirResult(t *testing.T) {
	h := newHarness()
	h.pollXid(
		xidResult("gpu_xid_149", verdict.Critical, nvlinkLine(1), nvlinkLine(3)),
		xidResult("gpu_xid_154", verdict.Info, recoveryLine("0x0", 2)),
	)

	events := h.events()
	assert.Equal(t, []string{"149.NETIR_LINK_EVT COMPONENT_RESET", "HEALTHY", "149.NETIR_LINK_EVT COMPONENT_RESET"},
		summaries(events))

	fatal := make([]bool, 0, len(events))
	for _, e := range events {
		fatal = append(fatal, e.IsFatal)
	}

	assert.Equal(t, []bool{true, false, true}, fatal)
}

// Each line is in exactly one window, so a repeat in the next window is new.
func TestXidEveryWindowIsPublished(t *testing.T) {
	h := newHarness()
	fault := xidResult("gpu_xid_48", verdict.Critical, xidLine(48, 1))

	h.pollXid(fault)
	h.pollXid(fault)

	assert.Len(t, h.events(), 2)
}

func TestXid154EachLineByWhereItGoes(t *testing.T) {
	for to, want := range map[string]string{
		"0x1":        "154 COMPONENT_RESET",
		"0x2":        "154 RESTART_VM",
		"0x3":        "154 CONTACT_SUPPORT",
		"0x4":        "154 COMPONENT_RESET",
		"0x5":        "154 NONE", // Recover IMEX Domain: unknown, and the result is INFO
		"0x6":        "154 RESTART_VM",
		"0x7":        "154 RESTART_VM",
		"not-a-code": "154 NONE",
		// NVHV could not read the line's action.
		"no action": "154 NONE",
	} {
		t.Run(to, func(t *testing.T) {
			h := newHarness()
			// Each line maps by its own action, not by the INFO severity.
			line := recoveryLine(to, 1)
			if to == "no action" {
				line.RecoveryAction = nil
			}

			h.pollXid(xidResult("gpu_xid_154", verdict.Info, line))

			require.NotEmpty(t, h.events())
			e := h.events()[0]
			assert.Equal(t, want, summary(e))
			assert.Equal(t, want != "154 NONE", e.IsFatal)
		})
	}
}

// A code the monitor doesn't know asks for support when the result is CRITICAL.
func TestXid154UnknownCodeWhenCritical(t *testing.T) {
	h := newHarness()
	h.pollXid(xidResult("gpu_xid_154", verdict.Critical, recoveryLine("0x5", 1)))

	require.Len(t, h.events(), 1)
	assert.Equal(t, "154 CONTACT_SUPPORT", summary(h.events()[0]))
	assert.True(t, h.events()[0].IsFatal)
}

func TestXid154BackToNoneClearsTheGPU(t *testing.T) {
	h := newHarness()
	h.pollXid(xidResult("gpu_xid_154", verdict.Info, recoveryLine("0x0", 1)))

	require.Len(t, h.events(), 1, "one HEALTHY event, so one recovery shows as one")

	e := h.events()[0]
	assert.True(t, e.IsHealthy)
	assert.False(t, e.IsFatal)
	assert.Empty(t, e.ErrorCode, "no error code, so every Xid fault of the GPU clears")
	assert.Equal(t, "NVHVXIDError", e.CheckName)
	assert.Equal(t, []*pb.Entity{
		{EntityType: "PCI", EntityValue: bus1},
		{EntityType: "GPU_UUID", EntityValue: gpu1},
	}, e.EntitiesImpacted)
}

// Across checks too: Xid 154 back to None clears only what was logged before.
func TestXidEventsInTheOrderOfTheirLines(t *testing.T) {
	h := newHarness()
	h.pollXid(
		xidResult("gpu_xid_154", verdict.Critical, recoveryLine("0x0", 1), recoveryLine("0x3", 3)),
		xidResult("gpu_xid_48", verdict.Critical, xidLine(48, 2)),
	)

	assert.Equal(t, []string{"HEALTHY", "48 COMPONENT_RESET", "154 CONTACT_SUPPORT"}, summaries(h.events()))
}

// The platform connector sorts by timestamp, so equal ones keep line order.
func TestXidEventsOfAWindowShareATimestamp(t *testing.T) {
	h := newHarness()
	h.m.cfg.Now = func() time.Time {
		h.now = h.now.Add(time.Millisecond)

		return h.now
	}

	h.pollXid(
		xidResult("gpu_xid_154", verdict.Critical, recoveryLine("0x0", 1)),
		xidResult("gpu_xid_48", verdict.Critical, xidLine(48, 2)),
	)

	require.Len(t, h.events(), 2)

	for _, e := range h.events() {
		assert.Equal(t, h.events()[0].GeneratedTimestamp.AsTime(), e.GeneratedTimestamp.AsTime())
	}
}

// Each distinct line is one event, and the events go out in batches.
func TestXidEventsArePublishedInBatches(t *testing.T) {
	lines := make([]verdict.XidEvent, xidBatchSize+1)
	for i := range lines {
		lines[i] = xidLine(48, int64(i+1))
		lines[i].Message += strconv.Itoa(i)
	}

	h := newHarness()
	h.pollXid(xidResult("gpu_xid_48", verdict.Critical, lines...))

	require.Len(t, h.batches, 2)
	assert.Len(t, h.batches[0], xidBatchSize)
	assert.Len(t, h.batches[1], 1)
}

// The grouped line repeats after a None line, so the fault stays.
func TestXidGroupedLinePlacedByItsLastLine(t *testing.T) {
	grouped := xidLine(48, 1)
	grouped.LastSequence = 3

	h := newHarness()
	h.pollXid(
		xidResult("gpu_xid_48", verdict.Critical, grouped),
		xidResult("gpu_xid_154", verdict.Info, recoveryLine("0x0", 2)),
	)

	assert.Equal(t, []string{"HEALTHY", "48 COMPONENT_RESET"}, summaries(h.events()))
}

func TestXidResultsTheMonitorCannotRead(t *testing.T) {
	unreadable := metrics.XidProcessingErrors.WithLabelValues("node-1", metrics.ReasonEventsUnreadable)
	noEvents := metrics.XidProcessingErrors.WithLabelValues("node-1", metrics.ReasonInsufficientData)
	beforeUnreadable, beforeNoEvents := testutil.ToFloat64(unreadable), testutil.ToFloat64(noEvents)

	bad := xidResult("gpu_xid_48", verdict.Critical)
	bad.XidEventsErr = errors.New("not a list")

	h := newHarness()
	h.pollXid(bad, xidResult("gpu_xid_79", verdict.Critical), xidResult("gpu_xid_13", verdict.Warning, xidLine(13, 1)))

	assert.Equal(t, []string{"13 NONE"}, summaries(h.events()), "the other results are still published")
	assert.InDelta(t, beforeUnreadable+1, testutil.ToFloat64(unreadable), 0)
	assert.InDelta(t, beforeNoEvents+1, testutil.ToFloat64(noEvents), 0)

	h.pollXid(xidPass)
	assert.Equal(t, start.Add(15*time.Second), *h.requests[len(h.requests)-1].XidFrom,
		"the window advances: reading it again would give the same answer")
}

func TestXidEventsSkipOtherChecks(t *testing.T) {
	noEvents := metrics.XidProcessingErrors.WithLabelValues("node-1", metrics.ReasonInsufficientData)
	before := testutil.ToFloat64(noEvents)

	h := newHarness()
	h.pollXid(result("row_remap", verdict.Critical, "GPU-1"))

	require.Len(t, h.events(), 1)
	assert.Equal(t, "NVHVRowRemap", h.events()[0].CheckName)
	assert.InDelta(t, before, testutil.ToFloat64(noEvents), 0, "a non-Xid result is not an Xid result without events")
}

func TestXidDisabled(t *testing.T) {
	h := newHarness()
	h.m.cfg.Xid.Enabled = false
	h.gpus = []gpumetadata.GPU{{UUID: gpu1, PCI: bus1}}
	h.resets = []gpureset.Reset{
		{Time: start.Add(5 * time.Second), UUID: gpu1, Success: false},
		{Time: start.Add(6 * time.Second), UUID: gpu1, Success: true},
	}
	failing := collectionResultIn("x", "xid", verdict.Unknown, "retry_collection")

	h.pollXid(xidResult("gpu_xid_48", verdict.Critical, xidLine(48, 1)), failing)
	h.now = h.now.Add(6 * time.Minute)
	h.poll(failing)

	assert.Empty(t, h.batches, "no Xid event, no reset event and no NVHVXIDCollectionFailure")
	assert.Len(t, h.requests, 2, "one call per poll: the GPU reset lines are not read, so they split no window")
	for i, from := range []time.Time{start, start.Add(15 * time.Second)} {
		req := h.requests[i]
		require.NotNil(t, req.XidFrom, "the window is sent, so NVHV reads only the new journal lines")
		assert.Equal(t, from, *req.XidFrom)
	}

	assert.Equal(t, h.now, *h.requests[1].XidTo)
	assert.Equal(t, h.now, h.m.lastTo, "the window still moves, so turning Xid on later sends nothing older")
}

func TestXidDisabledStillReportsOtherChecks(t *testing.T) {
	h := newHarness()
	h.m.cfg.Xid.Enabled = false

	h.pollXid(result("row_remap", verdict.Critical, "GPU-1"))

	require.Len(t, h.events(), 1)
	assert.Equal(t, "NVHVRowRemap", h.events()[0].CheckName)
}

func TestGPUResetSplitsTheWindow(t *testing.T) {
	h := newHarness()
	h.gpus = []gpumetadata.GPU{{UUID: gpu1, PCI: bus1}}
	reset := start.Add(5*time.Second + 7*time.Microsecond)
	h.resets = []gpureset.Reset{{Time: reset, UUID: gpu1, Success: true}}

	h.now = start.Add(15 * time.Second)
	h.pollVerdicts(
		&verdict.Verdict{Results: []verdict.Result{xidResult("gpu_xid_48", verdict.Critical, xidLine(48, 1))}},
		&verdict.Verdict{Results: []verdict.Result{xidResult("gpu_xid_79", verdict.Critical, xidLine(79, 1))}},
	)

	require.Len(t, h.requests, 2)
	assert.Equal(t, start, *h.requests[0].XidFrom)
	assert.Equal(t, reset, *h.requests[0].XidTo, "the first part ends at the reset line")
	assert.Equal(t, reset, *h.requests[1].XidFrom)
	assert.Equal(t, h.now, *h.requests[1].XidTo)

	assert.Equal(t, []string{"48 COMPONENT_RESET", "HEALTHY", "79 COMPONENT_RESET"}, summaries(h.events()),
		"Xids before the reset go out before its HEALTHY event, newer ones after it")

	healthy := h.events()[1]
	assert.Equal(t, "NVHVXIDError", healthy.CheckName)
	assert.Equal(t, []*pb.Entity{
		{EntityType: "PCI", EntityValue: bus1},
		{EntityType: "GPU_UUID", EntityValue: gpu1},
	}, healthy.EntitiesImpacted)
}

// A failed reset reboots the node, also when the GPU is not in the metadata
// file. Like a successful one, it goes out once NVHV has read the window up to it.
// A failed reset can break NVML or the driver, so its reboot request does not
// wait for NVHV, and it is sent once, also across a restart.
func TestGPUResetFailedRebootsTheNode(t *testing.T) {
	for name, tc := range map[string]struct {
		gpus []gpumetadata.GPU
		want []*pb.Entity
	}{
		"GPU in the metadata file": {
			[]gpumetadata.GPU{{UUID: gpu1, PCI: bus1}},
			[]*pb.Entity{{EntityType: "PCI", EntityValue: bus1}, {EntityType: "GPU_UUID", EntityValue: gpu1}},
		},
		"GPU not in the metadata file": {nil, []*pb.Entity{{EntityType: "GPU_UUID", EntityValue: gpu1}}},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness()
			h.gpus = tc.gpus
			reset := start.Add(5 * time.Second)
			h.resets = []gpureset.Reset{{Time: reset, UUID: gpu1, Success: false}}

			var saved statefile.State

			h.m.cfg.Save = func(s statefile.State) error { saved = s; return nil }

			h.now = start.Add(15 * time.Second)
			h.failWith(errors.New("unavailable"))

			require.Len(t, h.events(), 1, "sent while NVHV fails")
			e := h.events()[0]
			assert.Equal(t, "GPU_RESET_FAILURE RESTART_VM", summary(e))
			assert.True(t, e.IsFatal)
			assert.Equal(t, tc.want, e.EntitiesImpacted)
			assert.Equal(t, h.now, *h.requests[0].XidTo, "a failed reset does not split the window")
			assert.Equal(t, reset.UnixMicro(), saved.LastFailedResetMicros)

			h.now = start.Add(30 * time.Second)
			h.failWith(errors.New("unavailable"))
			assert.Len(t, h.events(), 1, "not sent again while the window is read again")

			h.m = h.restarted(&saved)
			h.poll(xidPass)
			assert.Len(t, h.events(), 1, "not sent again after a restart")
		})
	}
}

// Reset lines are read up to now, so a failed reset past the capped window is
// sent while NVHV fails.
func TestGPUResetFailedPastTheCappedWindow(t *testing.T) {
	for name, saved := range map[string]statefile.State{
		"window behind":  {XidLastToMicros: start.UnixMicro(), BootID: "boot-1"},
		"after a reboot": {XidLastToMicros: start.UnixMicro(), BootID: "boot-0"},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness()
			h.now = start.Add(3 * time.Hour)
			h.resets = []gpureset.Reset{{Time: h.now.Add(-time.Minute), UUID: gpu1, Success: false}}
			h.m = h.restarted(&saved)

			h.failWith(errors.New("unavailable"))

			assert.Contains(t, summaries(h.events()), "GPU_RESET_FAILURE RESTART_VM")
			_, to := h.lastWindow(t)
			assert.True(t, to.Before(h.resets[0].Time), "the NVHV window stays capped")
		})
	}
}

// A successful reset past the capped window splits it once the window gets there.
func TestGPUResetSucceededPastTheCappedWindow(t *testing.T) {
	h := newHarness()
	reset := start.Add(45 * time.Minute)
	h.resets = []gpureset.Reset{{Time: reset, UUID: gpu1, Success: true}}
	h.now = start.Add(time.Hour)

	h.pollXid(xidPass)
	assert.Len(t, h.requests, 1)
	assert.Empty(t, h.events())

	h.pollXid(xidPass)
	assert.Equal(t, reset, *h.requests[1].XidTo)
	assert.Equal(t, []string{"HEALTHY"}, summaries(h.events()))
}

func TestGPUResetFailedIsRetriedUntilDelivered(t *testing.T) {
	h := newHarness()
	h.resets = []gpureset.Reset{{Time: start.Add(5 * time.Second), UUID: gpu1, Success: false}}
	h.now = start.Add(15 * time.Second)

	h.failing = true
	h.pollXid(xidPass)
	assert.Empty(t, h.requests, "NVHV is not called before the failed reset is delivered")

	h.failing = false
	h.pollXid(xidPass)
	assert.Equal(t, []string{"GPU_RESET_FAILURE RESTART_VM"}, summaries(h.events()))
}

// A successful reset at or before a newer failed one is dropped: the failure
// goes out first, and the success would clear it.
func TestGPUResetSucceededBeforeAFailureIsDropped(t *testing.T) {
	h := newHarness()
	h.resets = []gpureset.Reset{
		{Time: start.Add(5 * time.Second), UUID: gpu1, Success: true},
		{Time: start.Add(10 * time.Second), UUID: gpu1, Success: false},
	}

	h.now = start.Add(15 * time.Second)
	h.pollXid(xidPass)

	assert.Len(t, h.requests, 1, "only successful resets split the window")
	assert.Equal(t, []string{"GPU_RESET_FAILURE RESTART_VM"}, summaries(h.events()))
}

func TestGPUResetSucceededAfterAFailureClearsIt(t *testing.T) {
	h := newHarness()
	h.resets = []gpureset.Reset{
		{Time: start.Add(5 * time.Second), UUID: gpu1, Success: false},
		{Time: start.Add(10 * time.Second), UUID: gpu1, Success: true},
	}

	h.now = start.Add(15 * time.Second)
	h.pollXid(xidPass)

	assert.Equal(t, []string{"GPU_RESET_FAILURE RESTART_VM", "HEALTHY"}, summaries(h.events()))
}

func TestRebootForgetsTheLastFailedReset(t *testing.T) {
	h := newHarness()
	cfg := h.config()
	cfg.SavedState = statefile.State{
		XidLastToMicros: start.UnixMicro(), LastFailedResetMicros: start.UnixMicro(), BootID: "boot-0",
	}

	var saved statefile.State

	cfg.Save = func(s statefile.State) error { saved = s; return nil }
	h.m = New(cfg)

	h.pollXid(xidPass)

	assert.Equal(t, "boot-1", saved.BootID)
	assert.Zero(t, saved.LastFailedResetMicros)
}

func TestGPUResetOfAGPUNotInTheMetadataFileSendsNothing(t *testing.T) {
	unknown := metrics.XidProcessingErrors.WithLabelValues("node-1", metrics.ReasonResetGPUUnknown)
	before := testutil.ToFloat64(unknown)

	h := newHarness()
	h.gpus = nil
	h.resets = []gpureset.Reset{{Time: start.Add(5 * time.Second), UUID: gpu1, Success: true}}

	h.pollXid(xidPass)

	assert.Empty(t, h.batches)
	assert.InDelta(t, before+1, testutil.ToFloat64(unknown), 0)

	h.pollXid(xidPass)
	assert.Empty(t, h.batches, "the reset line is not retried")
}

// The next poll resumes at the reset, so nothing before it is sent again.
func TestGPUResetSegmentFailing(t *testing.T) {
	h := newHarness()
	h.gpus = []gpumetadata.GPU{{UUID: gpu1, PCI: bus1}}
	reset := start.Add(5 * time.Second)
	h.resets = []gpureset.Reset{{Time: reset, UUID: gpu1, Success: true}}

	h.now = start.Add(15 * time.Second)
	unread := verdict.Result{CheckID: "gpu_xid_48", Category: "xid", Severity: verdict.Unknown}
	h.pollVerdicts(&verdict.Verdict{Results: []verdict.Result{xidPass}}, &verdict.Verdict{Results: []verdict.Result{unread}})

	assert.Equal(t, []string{"HEALTHY"}, summaries(h.events()))

	h.now = start.Add(30 * time.Second)
	h.poll(xidPass)

	from, _ := h.lastWindow(t)
	assert.Equal(t, reset, from)
	assert.Len(t, h.events(), 1, "the reset is not sent again")
}

// Held until CollectionFailureAfter, then the Xids go out without the resets.
func TestUnreadableResetLinesHoldTheWindowForAWhile(t *testing.T) {
	unreadable := metrics.XidProcessingErrors.WithLabelValues("node-1", metrics.ReasonResetLinesUnreadable)
	before := testutil.ToFloat64(unreadable)

	h := newHarness()
	h.resetsErr = errors.New("failed to open the host journal: no journal files were found")
	fault := xidResult("gpu_xid_48", verdict.Critical, xidLine(48, 1))

	h.pollXid(fault)

	assert.Empty(t, h.batches, "held")
	assert.Equal(t, start, h.m.lastTo)
	assert.InDelta(t, before+1, testutil.ToFloat64(unreadable), 0)

	h.now = h.now.Add(5 * time.Minute)
	h.poll(fault)

	assert.Equal(t, h.now, h.m.lastTo, "published without its resets")
	assert.Equal(t, []string{GPUResetUnreadableCheckName, XidCheckName}, checkNames(h.events()))
	raised := h.events()[0]
	assert.True(t, raised.IsFatal)
	assert.Contains(t, raised.Message, "no journal files were found")

	h.resetsErr = nil
	h.pollXid(xidPass)
	assert.True(t, h.m.resetsFailingSince.IsZero(), "a read that works ends the failure")
	cleared := h.events()[2]
	assert.Equal(t, GPUResetUnreadableCheckName, cleared.CheckName)
	assert.True(t, cleared.IsHealthy)
}

// A monitor restarted while the reset lines are still unreadable keeps
// NVHVGPUResetUnreadable raised: no false HEALTHY, and no second raise after
// CollectionFailureAfter. It is cleared once the lines are read.
func TestGPUResetUnreadableStaysRaisedAfterARestart(t *testing.T) {
	var saved statefile.State

	h := newHarness()
	h.m.cfg.Save = func(s statefile.State) error { saved = s; return nil }
	h.resetsErr = errors.New("unreadable")

	h.pollXid(xidPass)
	h.now = h.now.Add(5 * time.Minute)
	h.poll(xidPass)
	require.True(t, saved.GPUResetUnreadableRaised)

	h.m = h.restarted(&saved)
	h.m.cfg.Save = func(s statefile.State) error { saved = s; return nil }
	before := len(h.events())

	h.now = h.now.Add(15 * time.Second)
	h.pollXid(xidPass)
	assert.Equal(t, h.now, h.m.lastTo, "a raised outage does not hold the window again after a restart")

	h.now = h.now.Add(5 * time.Minute)
	h.poll(xidPass)

	assert.NotContains(t, checkNames(h.events()[before:]), GPUResetUnreadableCheckName)
	assert.True(t, saved.GPUResetUnreadableRaised)

	h.resetsErr = nil
	h.pollXid(xidPass)

	after := h.events()[before:]
	require.Len(t, after, 1)
	assert.Equal(t, GPUResetUnreadableCheckName, after[0].CheckName)
	assert.True(t, after[0].IsHealthy)
	assert.False(t, saved.GPUResetUnreadableRaised)
}

func checkNames(events []*pb.HealthEvent) []string {
	out := make([]string, 0, len(events))
	for _, e := range events {
		out = append(out, e.CheckName)
	}

	return out
}

func TestRebootClearsEveryXidFault(t *testing.T) {
	h := newHarness()
	h.now = start.Add(100_000 * time.Second)

	cfg := h.config()
	cfg.SavedState = statefile.State{XidLastToMicros: start.Add(50_000 * time.Second).UnixMicro(), BootID: "boot-0"}
	saved := cfg.SavedState
	cfg.Save = func(s statefile.State) error { saved = s; return nil }

	h.failing = true
	h.m = New(cfg)
	h.poll(xidPass)

	assert.Empty(t, h.requests, "no Xid polling until the HEALTHY event is delivered")
	assert.Equal(t, "boot-0", saved.BootID, "the old boot stays saved")

	h.failing = false
	h.m = h.restarted(&saved)
	h.m.cfg.Save = cfg.Save
	h.poll(xidPass)

	require.NotEmpty(t, h.events())
	e := h.events()[0]
	assert.Equal(t, "NVHVXIDError", e.CheckName)
	assert.True(t, e.IsHealthy)
	assert.Empty(t, e.EntitiesImpacted, "no entities: every Xid fault of the node clears")
	assert.Empty(t, e.ErrorCode)
	assert.Equal(t, "boot-1", saved.BootID)

	from, _ := h.lastWindow(t)
	assert.Equal(t, h.now.Add(-2*time.Hour), from, "the new boot is read from 2 hours back")
}

func TestRebootReadsFromTheConfiguredLookback(t *testing.T) {
	for name, tc := range map[string]struct {
		lookback time.Duration
		want     time.Duration
	}{
		"shorter": {lookback: 10 * time.Minute, want: 10 * time.Minute},
		"longer":  {lookback: 6 * time.Hour, want: 6 * time.Hour},
		"unset":   {lookback: 0, want: DefaultBootLookback},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness()
			h.now = start.Add(100_000 * time.Second)

			cfg := h.config()
			cfg.Xid.BootLookback = tc.lookback
			cfg.SavedState = statefile.State{XidLastToMicros: start.UnixMicro(), BootID: "boot-0"}
			h.m = New(cfg)
			h.poll(xidPass)

			from, to := h.lastWindow(t)
			assert.Equal(t, h.now.Add(-tc.want), from)
			assert.LessOrEqual(t, to.Sub(from), maxXidWindow, "a long lookback is read one window per poll")
		})
	}
}

func TestStateWithoutABootIsThisBoot(t *testing.T) {
	h := newHarness()
	h.now = start.Add(15 * time.Second)
	h.m = h.restarted(&statefile.State{XidLastToMicros: start.UnixMicro()})
	h.poll(xidPass)

	assert.Empty(t, h.batches)

	from, _ := h.lastWindow(t)
	assert.Equal(t, start, from)
}

func TestRebootWithXidDisabledSendsNothing(t *testing.T) {
	h := newHarness()
	h.now = start.Add(100_000 * time.Second)

	cfg := h.config()
	cfg.Xid.Enabled = false
	cfg.SavedState = statefile.State{XidLastToMicros: start.Add(50_000 * time.Second).UnixMicro(), BootID: "boot-0"}
	h.m = New(cfg)
	h.poll(xidPass)

	assert.Empty(t, h.batches)
	require.Len(t, h.requests, 1)
	assert.Equal(t, h.now.Add(-maxXidWindow), *h.requests[0].XidFrom,
		"the reboot lookback is longer than maxXidWindow; the Xid results are dropped, so it is cut")
}

func TestXidDisabledClearsARaisedXidCollectionFailure(t *testing.T) {
	h := newHarness()
	cfg := h.config()
	cfg.Xid.Enabled = false
	cfg.SavedState = statefile.State{
		CollectionRaised: []string{"xid"}, XidLastToMicros: start.UnixMicro(), BootID: "boot-1",
	}
	h.m = New(cfg)

	h.pollXid(result("row_remap", verdict.Pass))

	require.Len(t, h.events(), 1)
	assert.Equal(t, "NVHVXIDCollectionFailure", h.events()[0].CheckName)
	assert.True(t, h.events()[0].IsHealthy)
}

// xidCount is the XID event counter of GPU 1 on the test node for one code,
// fatality and health, under the default STORE_ONLY strategy.
func xidCount(code string, fatal, healthy bool) float64 {
	return xidCountFor(code, gpu1, fatal, healthy, "STORE_ONLY")
}

func xidCountFor(code, gpu string, fatal, healthy bool, strategy string) float64 {
	return testutil.ToFloat64(metrics.XIDEvents.WithLabelValues("node-1", code, gpu,
		strconv.FormatBool(fatal), strconv.FormatBool(healthy), strategy))
}

// One count per XID line, labelled by the code, GPU, fatality, health and
// strategy of its event.
func TestXIDEventsCountedByLabels(t *testing.T) {
	h := newHarness()
	h.m.cfg.Xid.ProcessingStrategy = pb.ProcessingStrategy_EXECUTE_REMEDIATION
	count := func(code, gpu string, fatal, healthy bool) float64 {
		return xidCountFor(code, gpu, fatal, healthy, "EXECUTE_REMEDIATION")
	}
	fatal48 := count("48", gpu1, true, false)
	warn13 := count("13", gpu1, false, false)
	healthy154 := count("", gpu1, false, true)
	nvlink := count("149.NETIR", gpu1, true, false)
	noGPU := count("46", "", true, false)
	otherStrategy := xidCount("48", true, false)

	nvlinkLine := xidLine(149, 4)
	nvlinkLine.NVLink5 = &verdict.NVLink5Detail{SubComponent: "NETIR"}
	noGPUResult := xidResult("gpu_xid_46", verdict.Critical, xidLine(46, 5))
	noGPUResult.ObservedStrings = map[string]string{} // no GPU UUID from NVHV

	h.pollXid(
		xidResult("gpu_xid_48", verdict.Critical, xidLine(48, 1), xidLine(48, 2)),
		xidResult("gpu_xid_13", verdict.Warning, xidLine(13, 3)),
		xidResult("gpu_xid_149", verdict.Critical, nvlinkLine),
		xidResult("gpu_xid_154", verdict.Info, recoveryLine("0x0", 6)),
	)
	h.gpus = nil // an event without a GPU: none in NVHV's result or the metadata file
	h.pollXid(noGPUResult)

	assert.InDelta(t, 2, count("48", gpu1, true, false)-fatal48, 0, "one per XID line, not per result")
	assert.InDelta(t, 1, count("13", gpu1, false, false)-warn13, 0, "a warning is not fatal")
	assert.InDelta(t, 1, count("", gpu1, false, true)-healthy154, 0, "a recovery line is a healthy event without an error code")
	assert.InDelta(t, 1, count("149.NETIR", gpu1, true, false)-nvlink, 0, "the sub-component is in the code")
	assert.InDelta(t, 1, count("46", "", true, false)-noGPU, 0, "no GPU, an empty gpu_uuid")
	assert.InDelta(t, 0, xidCount("48", true, false)-otherStrategy, 0, "the strategy of the event is its own label")
}

func TestXIDEventsNotCountedWhenPublishFailsThenOnceOnRetry(t *testing.T) {
	h := newHarness()
	before := xidCount("64", true, false)
	fault := xidResult("gpu_xid_64", verdict.Critical, xidLine(64, 1))

	h.failing = true
	h.pollXid(fault)
	assert.InDelta(t, 0, xidCount("64", true, false)-before, 0, "the window is read again, so the line is counted when delivered")

	h.failing = false
	h.pollXid(fault)
	assert.InDelta(t, 1, xidCount("64", true, false)-before, 0)
}

// A window of two batches, of which the platform connector refuses the full one
// for good: only the event of the other batch is counted, and nothing is sent again.
func TestXIDEventsNotCountedWhenRejected(t *testing.T) {
	h := newHarness()
	h.rejects = func(events []*pb.HealthEvent) bool { return len(events) == xidBatchSize }
	before := xidCount("64", true, false)

	lines := make([]verdict.XidEvent, xidBatchSize+1)
	for i := range lines {
		lines[i] = xidLine(64, int64(i+1))
		lines[i].Message += strconv.Itoa(i)
	}

	h.pollXid(xidResult("gpu_xid_64", verdict.Critical, lines...))
	assert.InDelta(t, 1, xidCount("64", true, false)-before, 0)

	_, end := h.lastWindow(t)
	h.now = h.now.Add(15 * time.Second)
	h.poll(xidPass)

	from, _ := h.lastWindow(t)
	assert.Equal(t, end, from, "the rejected window is not read again")
}

func TestXIDEventsNotCountedForInfoOrWhenXIDDisabled(t *testing.T) {
	h := newHarness()
	info := xidCount("157", false, false)

	h.pollXid(xidResult("gpu_xid_informational", verdict.Info, xidLine(157, 1)))
	assert.InDelta(t, 0, xidCount("157", false, false)-info, 0, "INFO results send no event")

	h.m.cfg.Xid.Enabled = false
	fatal48 := xidCount("48", true, false)
	h.pollXid(xidResult("gpu_xid_48", verdict.Critical, xidLine(48, 2)))
	assert.InDelta(t, 0, xidCount("48", true, false)-fatal48, 0)
}
