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
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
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

type dcgmHarness struct {
	*harness
	saved statefile.State
}

func newDCGMHarness(t *testing.T, edit func(*Config)) *dcgmHarness {
	t.Helper()

	h := &dcgmHarness{harness: &harness{now: time.Unix(2_000, 0)}}
	cfg := h.config()
	cfg.NodeName = "dcgm-node-" + t.Name()
	cfg.ProcessingStrategy = pb.ProcessingStrategy_STORE_ONLY
	cfg.Xid.Enabled = false
	cfg.DCGM = DCGMConfig{
		Enabled:            true,
		ProcessingStrategy: pb.ProcessingStrategy_EXECUTE_REMEDIATION,
		ChassisSerial:      func() string { return "CHASSIS-01" },
	}
	cfg.Save = func(s statefile.State) error {
		h.saved = s

		return nil
	}

	if edit != nil {
		edit(&cfg)
	}

	nodeLabel := prometheus.Labels{"node": cfg.NodeName}
	t.Cleanup(func() {
		metrics.DCGMActiveFaults.DeletePartialMatch(nodeLabel)
		metrics.DCGMSuppressedIncidents.DeletePartialMatch(nodeLabel)
		metrics.DCGMGPUCollectionErrors.DeletePartialMatch(nodeLabel)
	})

	h.m = New(cfg)

	return h
}

// restart replaces the monitor with one that continues from the saved state.
func (h *dcgmHarness) restart() {
	cfg := h.m.cfg
	cfg.SavedState = h.saved
	h.m = New(cfg)
}

func mustDCGMPolicy(t *testing.T, suppressed []string, overrides map[string]string) *DCGMPolicy {
	t.Helper()

	p, err := parseDCGMPolicy(suppressed, overrides)
	require.NoError(t, err)

	return p
}

func dcgmResult(checkID, category string, sev verdict.Severity, gpuUUID, pci string) verdict.Result {
	r := verdict.Result{
		CheckID:  checkID,
		Category: category,
		Severity: sev,
		ObservedStrings: map[string]string{
			dcgmObservedGPUID:      gpuUUID,
			dcgmObservedPCIAddress: pci,
		},
	}

	if gpuUUID != "" && sev != verdict.Pass && sev != verdict.Unknown {
		r.AffectedEntities = []string{gpuUUID}
	}

	switch sev {
	case verdict.Critical:
		r.OperationalState = "drain"
		r.RemediationActions = []string{"reset_gpu", "restart_os", "service_required"}
		r.Messages = []string{checkID + " failed on " + gpuUUID}
	case verdict.Warning:
		r.OperationalState = "monitor"
		r.Messages = []string{checkID + " warning on " + gpuUUID}
	case verdict.Info:
		r.OperationalState = "monitor"
		r.Messages = []string{"warm-up grace period"}
	case verdict.Pass, verdict.Unknown:
	}

	return r
}

func dcgmUnknownResult(checkID, category string, entities []string, msg string) verdict.Result {
	return verdict.Result{
		CheckID:            checkID,
		Category:           category,
		Severity:           verdict.Unknown,
		AffectedEntities:   entities,
		OperationalState:   "drain",
		RemediationActions: []string{"check_collection"},
		Messages:           []string{msg},
	}
}

func dcgmBusyResult(source string) verdict.Result {
	return verdict.Result{
		CheckID:            collectionSourceBusy,
		Category:           "node",
		Severity:           verdict.Unknown,
		OperationalState:   "drain",
		RemediationActions: []string{"retry_collection"},
		Messages:           []string{"source " + source + " busy"},
		ObservedStrings:    map[string]string{dcgmBusyObservedSource: source},
	}
}

func TestDCGMHealthyCase_EmitsOnlyBaselinesAndNeverFiresRemediation(t *testing.T) {
	h := newDCGMHarness(t, nil)

	clean := []verdict.Result{
		dcgmResult("dcgm_health_pci_replay_rate", "pcie", verdict.Pass, "GPU-1", "00000000:1A:00.0"),
		dcgmResult("dcgm_health_nvlink_down", "nvlink", verdict.Pass, "GPU-1", "00000000:1A:00.0"),
		dcgmResult("dcgm_health_row_remap_failure", "gpu", verdict.Pass, "GPU-1", "00000000:1A:00.0"),
		dcgmResult("dcgm_health_corrupt_inforom", "gpu", verdict.Pass, "GPU-1", "00000000:1A:00.0"),
		dcgmResult("dcgm_health_temp_violation", "gpu", verdict.Pass, "GPU-1", "00000000:1A:00.0"),
		dcgmResult("dcgm_health_power_unreadable", "gpu", verdict.Pass, "GPU-1", "00000000:1A:00.0"),
		dcgmResult("dcgm_health_gpu_recovery_reset", "gpu", verdict.Pass, "GPU-1", "00000000:1A:00.0"),
		dcgmResult("dcgm_health_unknown_gpu", "gpu", verdict.Pass, "GPU-1", "00000000:1A:00.0"),
	}

	h.poll(clean...)
	require.Len(t, h.batches, 1)

	var gotChecks []string

	for _, e := range h.batches[0] {
		assert.Equal(t, DCGMComponentClass, e.ComponentClass)
		assert.True(t, e.IsHealthy, "healthy case must never emit unhealthy event: %s", e.CheckName)
		assert.False(t, e.IsFatal, "healthy case must never emit fatal event: %s", e.CheckName)
		assert.Equal(t, pb.RecommendedAction_NONE, e.RecommendedAction)
		assert.Empty(t, e.ErrorCode)
		assert.Equal(t, pb.ProcessingStrategy_EXECUTE_REMEDIATION, e.ProcessingStrategy)
		assert.Equal(t, map[string]string{"chassis_serial": "CHASSIS-01"}, e.Metadata)

		if e.CheckName == DCGMConnectivityCheckName {
			assert.Empty(t, e.EntitiesImpacted)
		} else {
			assert.Equal(t, []*pb.Entity{
				{EntityType: "PCI", EntityValue: "0000:1a:00.0"},
				{EntityType: "GPU_UUID", EntityValue: "GPU-1"},
			}, e.EntitiesImpacted)
		}

		gotChecks = append(gotChecks, e.CheckName)
	}

	assert.ElementsMatch(t, []string{
		DCGMConnectivityCheckName, DCGMWatchAll, DCGMWatchDriver, DCGMWatchPcie, DCGMWatchNvlink,
		DCGMWatchMem, DCGMWatchInforom, DCGMWatchThermal, DCGMWatchPower,
	}, gotChecks)

	// Subsequent identical clean polls emit nothing.
	h.poll(clean...)
	h.poll(clean...)
	assert.Len(t, h.batches, 1)
}

func TestDCGMFaultMapping_NormalizedPCIAndActions(t *testing.T) {
	h := newDCGMHarness(t, nil)

	reboot := dcgmResult("dcgm_health_gpu_recovery_reboot", "gpu", verdict.Critical, "GPU-1", "00000000:1A:00.0")
	reboot.RemediationActions = []string{"restart_os", "service_required"}

	p2p := dcgmResult("dcgm_health_gpu_recovery_drain_p2p", "gpu", verdict.Critical, "GPU-1", "00000000:1A:00.0")
	p2p.RemediationActions = []string{"stop_p2p_traffic", "reset_gpu"}

	nvlinkShared := dcgmResult("dcgm_health_nvlink_down_shared_fabric", "nvlink", verdict.Critical, "GPU-1", "")
	nvlinkShared.RemediationActions = []string{"reset_gpu", "restart_os", "hold"}

	warn := dcgmResult("dcgm_health_pci_replay_rate", "pcie", verdict.Warning, "GPU-1", "00000000:1A:00.0")
	noPCI := dcgmResult("dcgm_health_row_remap_failure", "gpu", verdict.Critical, "GPU-no-pci", "")

	h.poll(reboot, p2p, nvlinkShared, warn, noPCI)
	require.Len(t, h.batches, 1)

	byCode := map[string]*pb.HealthEvent{}
	for _, e := range h.batches[0] {
		if !e.IsHealthy {
			assert.Equal(t, "true", e.Metadata[model.MetadataForcePublish])
			assert.Equal(t, "CHASSIS-01", e.Metadata[metadataChassisSerial])
			require.Len(t, e.ErrorCode, 1)
			byCode[e.ErrorCode[0]] = e
		}
	}

	gpuWithPCI := []*pb.Entity{
		{EntityType: "PCI", EntityValue: "0000:1a:00.0"},
		{EntityType: "GPU_UUID", EntityValue: "GPU-1"},
	}
	gpuOnly := []*pb.Entity{{EntityType: "GPU_UUID", EntityValue: "GPU-no-pci"}}
	require.Len(t, byCode, 5)
	for _, tc := range []struct {
		code, watch string
		action      pb.RecommendedAction
		entities    []*pb.Entity
	}{
		{"DCGM_FR_GPU_RECOVERY_REBOOT", DCGMWatchDriver, pb.RecommendedAction_RESTART_VM, gpuWithPCI},
		{"DCGM_FR_GPU_RECOVERY_DRAIN_P2P", DCGMWatchDriver, pb.RecommendedAction_CONTACT_SUPPORT, gpuWithPCI},
		// The shared-fabric result gets its missing PCI from another check in the same poll.
		{"DCGM_FR_NVLINK_DOWN", DCGMWatchNvlink, pb.RecommendedAction_COMPONENT_RESET, gpuWithPCI},
		{"DCGM_FR_PCI_REPLAY_RATE", DCGMWatchPcie, pb.RecommendedAction_NONE, gpuWithPCI},
		{"DCGM_FR_ROW_REMAP_FAILURE", DCGMWatchMem, pb.RecommendedAction_COMPONENT_RESET, gpuOnly},
	} {
		e := byCode[tc.code]
		require.NotNil(t, e, tc.code)
		assert.Equal(t, tc.watch, e.CheckName, tc.code)
		assert.Equal(t, tc.action, e.RecommendedAction, tc.code)
		assert.Equal(t, tc.action != pb.RecommendedAction_NONE, e.IsFatal, tc.code)
		assert.Equal(t, tc.entities, e.EntitiesImpacted, tc.code)
	}

	// Re-polling identical faults publishes nothing (reported once and held).
	h.poll(reboot, p2p, nvlinkShared, warn, noPCI)
	assert.Len(t, h.batches, 1)
}

func TestDCGMActionOverridesAndSuppression(t *testing.T) {
	h := newDCGMHarness(t, func(cfg *Config) {
		cfg.DCGM.Policy = mustDCGMPolicy(t,
			[]string{
				"DCGM_FR_CLOCK_THROTTLE_POWER",
				"DCGM_FR_NVLINK_ERROR_CRITICAL:WARN",
			},
			map[string]string{
				"DCGM_FR_ROW_REMAP_FAILURE":    "NONE",
				"DCGM_FR_CORRUPT_INFOROM:WARN": "COMPONENT_RESET",
				"DCGM_FR_NVLINK_DOWN:FAIL":     "RESTART_VM",
			},
		)
	})

	suppressedBefore := testutil.ToFloat64(
		metrics.DCGMSuppressedIncidents.WithLabelValues(h.m.cfg.NodeName, "DCGM_FR_CLOCKS_EVENT_POWER"),
	)

	h.poll(
		// Alias suppression: DCGM_FR_CLOCK_THROTTLE_POWER suppresses dcgm_health_clocks_event_power (FAIL).
		dcgmResult("dcgm_health_clocks_event_power", "gpu", verdict.Critical, "GPU-1", "0000:1a:00.0"),
		// Severity-scoped suppression: WARN dropped, FAIL kept on another GPU.
		dcgmResult("dcgm_health_nvlink_error_critical", "nvlink", verdict.Warning, "GPU-1", "0000:1a:00.0"),
		dcgmResult("dcgm_health_nvlink_error_critical", "nvlink", verdict.Critical, "GPU-2", "0000:1b:00.0"),
		// Bidirectional overrides.
		dcgmResult("dcgm_health_row_remap_failure", "gpu", verdict.Critical, "GPU-1", "0000:1a:00.0"),
		dcgmResult("dcgm_health_corrupt_inforom", "gpu", verdict.Warning, "GPU-1", "0000:1a:00.0"),
		dcgmResult("dcgm_health_nvlink_down", "nvlink", verdict.Critical, "GPU-1", "0000:1a:00.0"),
	)

	require.Len(t, h.batches, 1)
	assert.InDelta(t, suppressedBefore+1,
		testutil.ToFloat64(metrics.DCGMSuppressedIncidents.WithLabelValues(h.m.cfg.NodeName, "DCGM_FR_CLOCKS_EVENT_POWER")), 0)

	unhealthy := map[string]*pb.HealthEvent{}
	nvlinkCritGPUs := []string{}
	healthyChecks := map[string]bool{}

	for _, e := range h.batches[0] {
		if e.IsHealthy {
			healthyChecks[e.CheckName] = true

			continue
		}

		if e.ErrorCode[0] == "DCGM_FR_NVLINK_ERROR_CRITICAL" {
			nvlinkCritGPUs = append(nvlinkCritGPUs, e.EntitiesImpacted[1].EntityValue)
		}

		unhealthy[e.ErrorCode[0]] = e
	}

	// Power watch had its only fault suppressed -> emits healthy baseline.
	assert.True(t, healthyChecks[DCGMWatchPower])
	assert.NotContains(t, unhealthy, "DCGM_FR_CLOCKS_EVENT_POWER")

	// NVLink error critical kept ONLY on GPU-2 (FAIL), dropped on GPU-1 (WARN).
	require.Equal(t, []string{"GPU-2"}, nvlinkCritGPUs)

	// Row remap overridden to NONE -> non-fatal.
	eMem := unhealthy["DCGM_FR_ROW_REMAP_FAILURE"]
	require.NotNil(t, eMem)
	assert.False(t, eMem.IsFatal)
	assert.Equal(t, pb.RecommendedAction_NONE, eMem.RecommendedAction)

	// Corrupt InfoROM WARN overridden to COMPONENT_RESET -> fatal.
	eInfo := unhealthy["DCGM_FR_CORRUPT_INFOROM"]
	require.NotNil(t, eInfo)
	assert.True(t, eInfo.IsFatal)
	assert.Equal(t, pb.RecommendedAction_COMPONENT_RESET, eInfo.RecommendedAction)

	// NVLink down FAIL overridden to RESTART_VM.
	eDown := unhealthy["DCGM_FR_NVLINK_DOWN"]
	require.NotNil(t, eDown)
	assert.True(t, eDown.IsFatal)
	assert.Equal(t, pb.RecommendedAction_RESTART_VM, eDown.RecommendedAction)

	// GPU-2's suppressed WARN counts as absent, so this complete poll clears its FAIL.
	nvlinkGauge := metrics.DCGMActiveFaults.WithLabelValues(
		h.m.cfg.NodeName, DCGMWatchNvlink, "GPU-2", "DCGM_FR_NVLINK_ERROR_CRITICAL", "true", "EXECUTE_REMEDIATION",
	)
	assert.InDelta(t, 1, testutil.ToFloat64(nvlinkGauge), 0)
	h.poll(dcgmResult("dcgm_health_nvlink_error_critical", "nvlink", verdict.Warning, "GPU-2", "0000:1b:00.0"))
	require.Len(t, h.batches, 2)
	require.Len(t, h.batches[1], 1)
	recovery := h.batches[1][0]
	assert.True(t, recovery.IsHealthy)
	assert.Equal(t, DCGMWatchNvlink, recovery.CheckName)
	assert.Equal(t, unhealthy["DCGM_FR_NVLINK_ERROR_CRITICAL"].EntitiesImpacted, recovery.EntitiesImpacted)
	assert.Empty(t, recovery.ErrorCode)
	assert.InDelta(t, 0, testutil.ToFloat64(nvlinkGauge), 0)

	h.poll(dcgmResult("dcgm_health_nvlink_error_critical", "nvlink", verdict.Pass, "GPU-2", "0000:1b:00.0"))
	assert.Len(t, h.batches, 2, "PASS must not repeat the recovery")
}

func TestDCGMCatchAll_NumericCodes(t *testing.T) {
	h := newDCGMHarness(t, nil)

	catchAll := dcgmResult("dcgm_health_unknown_gpu", "gpu", verdict.Warning, "GPU-1", "0000:1a:00.0")
	catchAll.DCGMUnknownCodes = map[int64]int64{
		123: 20, // FAIL -> NONE, non-fatal
		998: 10, // WARN -> NONE, non-fatal
	}

	h.poll(catchAll)
	require.Len(t, h.batches, 1)

	byCode := map[string]*pb.HealthEvent{}
	for _, e := range h.batches[0] {
		if !e.IsHealthy {
			assert.Equal(t, DCGMWatchAll, e.CheckName)
			byCode[e.ErrorCode[0]] = e
		}
	}

	require.Len(t, byCode, 2)

	for _, code := range []string{"123", "998"} {
		require.Contains(t, byCode, code)
		assert.Equal(t, pb.RecommendedAction_NONE, byCode[code].RecommendedAction, code)
		assert.False(t, byCode[code].IsFatal, code)
	}

	// NVLink catch-all routes to NVHVGpuNvlinkWatch; malformed empty dcgm_unknown_codes holds recovery until PASS.
	nvUnknown := dcgmResult("dcgm_health_unknown_nvlink", "nvlink", verdict.Warning, "GPU-1", "0000:1a:00.0")
	nvUnknown.DCGMUnknownCodes = map[int64]int64{998: 20}
	nvPass := dcgmResult("dcgm_health_nvlink_down", "nvlink", verdict.Pass, "GPU-1", "0000:1a:00.0")
	h.poll(nvPass, nvUnknown)
	require.Len(t, h.batches, 2)
	assert.Equal(t, DCGMWatchNvlink, h.batches[1][0].CheckName)
	assert.Equal(t, []string{"998"}, h.batches[1][0].ErrorCode)
	assert.False(t, h.batches[1][0].IsFatal)

	h.poll(nvPass, dcgmResult("dcgm_health_unknown_nvlink", "nvlink", verdict.Warning, "GPU-1", "0000:1a:00.0"))
	assert.Len(t, h.batches, 2, "empty dcgm_unknown_codes must hold recovery fail-closed")

	h.poll(nvPass, dcgmResult("dcgm_health_unknown_nvlink", "nvlink", verdict.Pass, "GPU-1", "0000:1a:00.0"))
	require.Len(t, h.batches, 3)
	assert.True(t, h.batches[2][0].IsHealthy)
	assert.Equal(t, DCGMWatchNvlink, h.batches[2][0].CheckName)
}

func TestDCGMEscalationNeverDowngradesUntilPass(t *testing.T) {
	h := newDCGMHarness(t, nil)

	// Poll 1: WARN (non-fatal NONE).
	h.poll(dcgmResult("dcgm_health_pci_replay_rate", "pcie", verdict.Warning, "GPU-1", "0000:1a:00.0"))
	require.Len(t, h.batches, 1)

	warnGauge := metrics.DCGMActiveFaults.WithLabelValues(
		h.m.cfg.NodeName, DCGMWatchPcie, "GPU-1", "DCGM_FR_PCI_REPLAY_RATE", "false", "EXECUTE_REMEDIATION",
	)
	fatalGauge := metrics.DCGMActiveFaults.WithLabelValues(
		h.m.cfg.NodeName, DCGMWatchPcie, "GPU-1", "DCGM_FR_PCI_REPLAY_RATE", "true", "EXECUTE_REMEDIATION",
	)

	assert.InDelta(t, 1, testutil.ToFloat64(warnGauge), 0)

	// Poll 2: escalates WARN -> FAIL (fatal COMPONENT_RESET).
	h.poll(dcgmResult("dcgm_health_pci_replay_rate", "pcie", verdict.Critical, "GPU-1", "0000:1a:00.0"))
	require.Len(t, h.batches, 2)
	require.Len(t, h.batches[1], 1)
	assert.True(t, h.batches[1][0].IsFatal)
	assert.Equal(t, pb.RecommendedAction_COMPONENT_RESET, h.batches[1][0].RecommendedAction)
	assert.InDelta(t, 0, testutil.ToFloat64(warnGauge), 0)
	assert.InDelta(t, 1, testutil.ToFloat64(fatalGauge), 0)

	// Poll 3: drops to WARN without PASS -> must NOT downgrade.
	h.poll(dcgmResult("dcgm_health_pci_replay_rate", "pcie", verdict.Warning, "GPU-1", "0000:1a:00.0"))
	assert.Len(t, h.batches, 2, "active fatal fault must never downgrade to WARN until PASS")
	assert.InDelta(t, 1, testutil.ToFloat64(fatalGauge), 0)

	// Poll 4: PASS -> clears active fatal fault.
	h.poll(dcgmResult("dcgm_health_pci_replay_rate", "pcie", verdict.Pass, "GPU-1", "0000:1a:00.0"))
	require.Len(t, h.batches, 3)
	require.Len(t, h.batches[2], 1)
	assert.True(t, h.batches[2][0].IsHealthy)
	assert.Empty(t, h.batches[2][0].ErrorCode)
	assert.InDelta(t, 0, testutil.ToFloat64(fatalGauge), 0)

	// Even when :WARN is overridden to a weaker fatal action, an active fatal FAIL
	// must never downgrade to WARN until PASS.
	h2 := newDCGMHarness(t, func(cfg *Config) {
		cfg.DCGM.Policy = mustDCGMPolicy(t, nil, map[string]string{
			"DCGM_FR_CORRUPT_INFOROM:WARN": "COMPONENT_RESET",
			"DCGM_FR_CORRUPT_INFOROM:FAIL": "RESTART_VM",
		})
	})
	h2.poll(dcgmResult("dcgm_health_corrupt_inforom", "gpu", verdict.Critical, "GPU-1", "0000:1a:00.0"))
	require.Len(t, h2.batches, 1)
	h2.poll(dcgmResult("dcgm_health_corrupt_inforom", "gpu", verdict.Warning, "GPU-1", "0000:1a:00.0"))
	assert.Len(t, h2.batches, 1, "active fatal FAIL must not downgrade to weaker fatal WARN until PASS")
}

func TestDCGMPartialAndWatchWideRecoveryAndBatchOrdering(t *testing.T) {
	tick := time.Unix(2_000, 0)
	h := newDCGMHarness(t, func(cfg *Config) {
		cfg.Now = func() time.Time {
			tick = tick.Add(time.Millisecond)

			return tick
		}
	})

	// Poll 1: two active codes on NVHVGpuMemWatch (GPU-1).
	h.poll(
		dcgmResult("dcgm_health_row_remap_failure", "gpu", verdict.Critical, "GPU-1", "0000:1a:00.0"),
		dcgmResult("dcgm_health_pending_row_remap", "gpu", verdict.Critical, "GPU-1", "0000:1a:00.0"),
		dcgmResult("dcgm_health_sram_threshold", "gpu", verdict.Pass, "GPU-1", "0000:1a:00.0"),
	)
	require.Len(t, h.batches, 1)

	// Poll 2: row_remap_failure clears while pending_row_remap stays AND
	// sram_threshold fires simultaneously -> unhealthy event MUST precede healthy event,
	// and recovery carries ["DCGM_FR_ROW_REMAP_FAILURE"].
	h.poll(
		dcgmResult("dcgm_health_row_remap_failure", "gpu", verdict.Pass, "GPU-1", "0000:1a:00.0"),
		dcgmResult("dcgm_health_pending_row_remap", "gpu", verdict.Critical, "GPU-1", "0000:1a:00.0"),
		dcgmResult("dcgm_health_sram_threshold", "gpu", verdict.Critical, "GPU-1", "0000:1a:00.0"),
	)
	require.Len(t, h.batches, 2)
	require.Len(t, h.batches[1], 2)
	assert.False(t, h.batches[1][0].IsHealthy, "unhealthy events must precede healthy events")
	require.NotNil(t, h.batches[1][0].GeneratedTimestamp)
	assert.Equal(t, h.batches[1][0].GeneratedTimestamp.AsTime(), h.batches[1][1].GeneratedTimestamp.AsTime())
	assert.Equal(t, []string{"DCGM_FR_SRAM_THRESHOLD"}, h.batches[1][0].ErrorCode)
	assert.True(t, h.batches[1][1].IsHealthy)
	assert.Equal(t, []string{"DCGM_FR_ROW_REMAP_FAILURE"}, h.batches[1][1].ErrorCode)
	assert.Equal(t, []*pb.Entity{
		{EntityType: "PCI", EntityValue: "0000:1a:00.0"},
		{EntityType: "GPU_UUID", EntityValue: "GPU-1"},
	}, h.batches[1][1].EntitiesImpacted)

	// Poll 3: all Memory codes clear -> single watch-wide healthy event (errorCode: []).
	h.poll(
		dcgmResult("dcgm_health_row_remap_failure", "gpu", verdict.Pass, "GPU-1", "0000:1a:00.0"),
		dcgmResult("dcgm_health_pending_row_remap", "gpu", verdict.Pass, "GPU-1", "0000:1a:00.0"),
		dcgmResult("dcgm_health_sram_threshold", "gpu", verdict.Pass, "GPU-1", "0000:1a:00.0"),
	)
	require.Len(t, h.batches, 3)
	require.Len(t, h.batches[2], 1)
	assert.True(t, h.batches[2][0].IsHealthy)
	assert.Empty(t, h.batches[2][0].ErrorCode)
	assert.Equal(t, []*pb.Entity{
		{EntityType: "PCI", EntityValue: "0000:1a:00.0"},
		{EntityType: "GPU_UUID", EntityValue: "GPU-1"},
	}, h.batches[2][0].EntitiesImpacted)
}

func TestDCGMWarmupInfoHoldsBaselineAndRecovery(t *testing.T) {
	h := newDCGMHarness(t, nil)

	// Poll 1: PCIe is in INFO warm-up -> holds PCIe baseline (only connectivity baseline emits).
	h.poll(dcgmResult("dcgm_health_pci_replay_rate", "pcie", verdict.Info, "GPU-1", "0000:1a:00.0"))
	require.Len(t, h.batches, 1)
	require.Len(t, h.batches[0], 1)
	assert.Equal(t, DCGMConnectivityCheckName, h.batches[0][0].CheckName)

	// Poll 2: warm-up completes with PASS -> PCIe baseline emits now.
	h.poll(dcgmResult("dcgm_health_pci_replay_rate", "pcie", verdict.Pass, "GPU-1", "0000:1a:00.0"))
	require.Len(t, h.batches, 2)
	require.Len(t, h.batches[1], 1)
	assert.Equal(t, DCGMWatchPcie, h.batches[1][0].CheckName)
	assert.True(t, h.batches[1][0].IsHealthy)

	// Poll 3: fault fires; Poll 4: INFO warm-up (e.g. hostengine restart) must hold recovery.
	h.poll(dcgmResult("dcgm_health_pci_replay_rate", "pcie", verdict.Critical, "GPU-1", "0000:1a:00.0"))
	require.Len(t, h.batches, 3)
	h.poll(dcgmResult("dcgm_health_pci_replay_rate", "pcie", verdict.Info, "GPU-1", "0000:1a:00.0"))
	assert.Len(t, h.batches, 3, "INFO must hold active fault recovery")
}

func TestDCGMFailedPublishDoesNotCommitState(t *testing.T) {
	h := newDCGMHarness(t, func(cfg *Config) { cfg.DCGM.ChassisSerial = nil })
	fault := dcgmResult("dcgm_health_row_remap_failure", "gpu", verdict.Critical, "GPU-1", "0000:1a:00.0")

	h.failing = true
	h.poll(fault)
	assert.Empty(t, h.batches)

	gauge := metrics.DCGMActiveFaults.WithLabelValues(
		h.m.cfg.NodeName, DCGMWatchMem, "GPU-1", "DCGM_FR_ROW_REMAP_FAILURE", "true", "EXECUTE_REMEDIATION",
	)
	assert.InDelta(t, 0, testutil.ToFloat64(gauge), 0, "gauge must not update when publish fails")

	h.failing = false
	h.poll(fault)
	require.Len(t, h.batches, 1)
	assert.Equal(t, map[string]string{model.MetadataForcePublish: "true"}, h.batches[0][0].Metadata)
	assert.InDelta(t, 1, testutil.ToFloat64(gauge), 0)
}

func TestDCGMConnectivityOutage_RestartUsesConfiguredStrategy(t *testing.T) {
	for _, tc := range []struct {
		name   string
		result []verdict.Result
	}{
		{
			name:   "whole-DCGM UNKNOWN source failure",
			result: []verdict.Result{dcgmUnknownResult("dcgm_health_row_remap_failure", "gpu", []string{dcgmSourceEntity}, "DCGM_ST_CONNECTION_NOT_VALID")},
		},
		{
			name: "source failure plus unnamed provisional GPUs (established session timeout)",
			result: []verdict.Result{
				dcgmUnknownResult("dcgm_health_row_remap_failure", "gpu", []string{dcgmSourceEntity}, "DCGM_ST_TIMEOUT"),
				dcgmUnknownResult("dcgm_health_row_remap_failure", "gpu", nil, "GPU UUID unavailable; DCGM_ST_TIMEOUT"),
			},
		},
		{
			name:   "collection_source_busy source=dcgm",
			result: []verdict.Result{dcgmBusyResult("dcgm")},
		},
		{
			name:   "collection_source_busy source=gpu.dcgm",
			result: []verdict.Result{dcgmBusyResult("gpu.dcgm")},
		},
		{
			name:   "zero dcgm_health checks evaluated",
			result: []verdict.Result{xidPass},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newDCGMHarness(t, func(cfg *Config) {
				cfg.DCGM.ProcessingStrategy = pb.ProcessingStrategy_STORE_ONLY
			})

			// Start outage at t=0.
			h.poll(tc.result...)
			h.now = h.now.Add(2 * time.Minute)

			// Brief NVHV sidecar restart (< 5m) must NOT reset the DCGM outage timer.
			h.fail()
			h.now = h.now.Add(3 * time.Minute)

			// At t=5m total, NVHVDcgmConnectivityFailure fires (and NO generic NVHV*CollectionFailure!).
			h.poll(tc.result...)
			require.Len(t, h.batches, 1)
			require.Len(t, h.batches[0], 1)

			ev := h.batches[0][0]
			assert.Equal(t, DCGMConnectivityCheckName, ev.CheckName)
			assert.Equal(t, DCGMComponentClass, ev.ComponentClass)
			assert.False(t, ev.IsHealthy)
			assert.True(t, ev.IsFatal)
			assert.Equal(t, pb.RecommendedAction_CONTACT_SUPPORT, ev.RecommendedAction)
			assert.Equal(t, []string{DCGMConnectivityErrorCode}, ev.ErrorCode)
			assert.Empty(t, ev.EntitiesImpacted)
			assert.Equal(t, pb.ProcessingStrategy_STORE_ONLY, ev.ProcessingStrategy)
			assert.False(t, h.saved.DCGMConnectivity)

			// STORE_ONLY does not bypass the new monitor's grace period.
			cfg2 := h.m.cfg
			cfg2.SavedState = h.saved
			cfg2.DCGM.ProcessingStrategy = pb.ProcessingStrategy_EXECUTE_REMEDIATION
			h.m = New(cfg2)
			h.poll(tc.result...)
			require.Len(t, h.batches, 1)
			h.now = h.now.Add(5 * time.Minute)
			h.poll(tc.result...)
			require.Len(t, h.batches, 2)
			assert.Equal(t, DCGMConnectivityCheckName, h.batches[1][0].CheckName)
			assert.False(t, h.batches[1][0].IsHealthy)
			assert.Equal(t, pb.ProcessingStrategy_EXECUTE_REMEDIATION, h.batches[1][0].ProcessingStrategy)
			require.True(t, h.saved.DCGMConnectivity)
			assert.InDelta(t, 1, testutil.ToFloat64(metrics.DCGMActiveFaults.WithLabelValues(
				h.m.cfg.NodeName, DCGMConnectivityCheckName, "", DCGMConnectivityErrorCode, "true", "EXECUTE_REMEDIATION",
			)), 0)

			// A saved EXECUTE_REMEDIATION fault cannot override the operator's new strategy.
			cfg3 := cfg2
			cfg3.SavedState = h.saved
			cfg3.DCGM.ProcessingStrategy = pb.ProcessingStrategy_STORE_ONLY
			// A new process starts with no series, even for a strategy used before.
			metrics.DCGMActiveFaults.DeletePartialMatch(prometheus.Labels{"node": cfg3.NodeName})
			h.m = New(cfg3)
			connStoreOnlyGauge := metrics.DCGMActiveFaults.WithLabelValues(
				h.m.cfg.NodeName, DCGMConnectivityCheckName, "", DCGMConnectivityErrorCode, "true", "STORE_ONLY",
			)
			assert.InDelta(t, 1, testutil.ToFloat64(connStoreOnlyGauge), 0)
			h.poll(dcgmResult("dcgm_health_row_remap_failure", "gpu", verdict.Pass, "GPU-1", "0000:1a:00.0"))

			require.Len(t, h.batches, 3)

			var connRecovery *pb.HealthEvent
			for _, e := range h.batches[2] {
				if e.CheckName == DCGMConnectivityCheckName {
					connRecovery = e
				}
			}

			require.NotNil(t, connRecovery)
			assert.True(t, connRecovery.IsHealthy)
			assert.NotContains(t, connRecovery.Metadata, model.MetadataForcePublish)
			assert.False(t, connRecovery.IsFatal)
			assert.Empty(t, connRecovery.ErrorCode)
			assert.Equal(t, pb.RecommendedAction_NONE, connRecovery.RecommendedAction)
			assert.Equal(t, pb.ProcessingStrategy_STORE_ONLY, connRecovery.ProcessingStrategy)
			assert.False(t, h.saved.DCGMConnectivity)
			assert.InDelta(t, 0, testutil.ToFloat64(connStoreOnlyGauge), 0)
		})
	}
}

func TestDCGMPerGPUCollectionFailure_PreservesUUIDOnlyIdentity(t *testing.T) {
	h := newDCGMHarness(t, nil)

	// Two failed checks on the only GPU count as one collection error, not a connectivity outage.
	const detail = "DCGM health unavailable for GPU GPU-1 (PCI 00000000:1A:00.0): DCGM_ST_GPU_IS_LOST"
	mem := dcgmUnknownResult("dcgm_health_row_remap_failure", "gpu", []string{"GPU-1"}, detail)
	pcie := dcgmUnknownResult("dcgm_health_pci_replay_rate", "pcie", []string{"GPU-1"}, detail)
	errCounter := metrics.DCGMGPUCollectionErrors.WithLabelValues(h.m.cfg.NodeName, "GPU-1")
	before := testutil.ToFloat64(errCounter)

	h.poll(mem, pcie)
	require.Len(t, h.batches, 1)
	require.Len(t, h.batches[0], 1)
	assert.Equal(t, DCGMConnectivityCheckName, h.batches[0][0].CheckName)
	assert.True(t, h.batches[0][0].IsHealthy, "DCGM answered even though it could not read the GPU")
	assert.InDelta(t, before+1, testutil.ToFloat64(errCounter), 0)

	h.now = h.now.Add(5 * time.Minute)
	h.poll(mem, pcie)
	require.Len(t, h.batches, 2)
	require.Len(t, h.batches[1], 1)

	ev := h.batches[1][0]
	assert.Equal(t, DCGMGPUCollectionCheckName, ev.CheckName)
	assert.Equal(t, DCGMComponentClass, ev.ComponentClass)
	assert.False(t, ev.IsHealthy)
	assert.True(t, ev.IsFatal)
	assert.Equal(t, pb.RecommendedAction_CONTACT_SUPPORT, ev.RecommendedAction)
	assert.Equal(t, []string{DCGMGPUCollectionErrorCode}, ev.ErrorCode)
	assert.Equal(t, []*pb.Entity{{EntityType: "GPU_UUID", EntityValue: "GPU-1"}}, ev.EntitiesImpacted,
		"diagnostic text is not a source of GPU identity")
	require.Contains(t, h.saved.DCGMGPUCollection, "GPU-1")
	gpuGauge := metrics.DCGMActiveFaults.WithLabelValues(
		h.m.cfg.NodeName, DCGMGPUCollectionCheckName, "GPU-1", DCGMGPUCollectionErrorCode, "true", "EXECUTE_REMEDIATION",
	)
	assert.InDelta(t, 1, testutil.ToFloat64(gpuGauge), 0)

	// The recovery must match the original entities even though the PCI address is now available.
	h.poll(dcgmResult("dcgm_health_row_remap_failure", "gpu", verdict.Pass, "GPU-1", "00000000:1A:00.0"))
	require.Len(t, h.batches, 3)

	var gpuRecovery *pb.HealthEvent
	for _, e := range h.batches[2] {
		if e.CheckName == DCGMGPUCollectionCheckName {
			gpuRecovery = e
		}
	}

	require.NotNil(t, gpuRecovery)
	assert.True(t, gpuRecovery.IsHealthy)
	assert.Empty(t, gpuRecovery.ErrorCode)
	assert.Equal(t, ev.EntitiesImpacted, gpuRecovery.EntitiesImpacted)
	assert.Empty(t, h.saved.DCGMGPUCollection)
	assert.InDelta(t, 0, testutil.ToFloat64(gpuGauge), 0)
}

func TestDCGMPerGPUCollectionFailure_CutoverAndMultiGPUIsolation(t *testing.T) {
	h := newDCGMHarness(t, func(cfg *Config) {
		cfg.DCGM.ProcessingStrategy = pb.ProcessingStrategy_STORE_ONLY
	})

	// Poll 1: GPU-1 has active Mem fault; GPU-2 is healthy.
	h.poll(
		dcgmResult("dcgm_health_row_remap_failure", "gpu", verdict.Critical, "GPU-1", "0000:1a:00.0"),
		dcgmResult("dcgm_health_row_remap_failure", "gpu", verdict.Pass, "GPU-2", "0000:1b:00.0"),
	)
	require.Len(t, h.batches, 1)

	// Poll 2..3: GPU-1 loses DCGM collection for 5m while GPU-2 continues reporting faults & recovering.
	gpu1Lost := dcgmUnknownResult("dcgm_health_row_remap_failure", "gpu", []string{"GPU-1"}, "DCGM_ST_GPU_IS_LOST")
	gpu2Fault := dcgmResult("dcgm_health_row_remap_failure", "gpu", verdict.Critical, "GPU-2", "0000:1b:00.0")
	gpu2Pass := dcgmResult("dcgm_health_row_remap_failure", "gpu", verdict.Pass, "GPU-2", "0000:1b:00.0")

	h.poll(gpu1Lost, gpu2Fault)
	require.Len(t, h.batches, 2, "GPU-2 fault still publishes while GPU-1 is failing collection")
	assert.Equal(t, "GPU-2", h.batches[1][0].EntitiesImpacted[1].EntityValue)

	h.now = h.now.Add(5 * time.Minute)
	h.poll(gpu1Lost, gpu2Pass)
	require.Len(t, h.batches, 3)

	// Unhealthy GPU-1 collection failure must precede GPU-2 healthy recovery.
	require.Len(t, h.batches[2], 2)
	assert.False(t, h.batches[2][0].IsHealthy)
	assert.Equal(t, DCGMGPUCollectionCheckName, h.batches[2][0].CheckName)
	assert.Equal(t, pb.ProcessingStrategy_STORE_ONLY, h.batches[2][0].ProcessingStrategy)
	assert.Equal(t, "0000:1a:00.0", h.batches[2][0].EntitiesImpacted[0].EntityValue, "PCI comes from live cache")
	assert.True(t, h.batches[2][1].IsHealthy)
	assert.Equal(t, DCGMWatchMem, h.batches[2][1].CheckName)

	assert.Empty(t, h.saved.DCGMGPUCollection)

	// Cutover from STORE_ONLY to EXECUTE_REMEDIATION starts a fresh grace period and persists the actionable outage.
	cfg2 := h.m.cfg
	cfg2.SavedState = h.saved
	cfg2.DCGM.ProcessingStrategy = pb.ProcessingStrategy_EXECUTE_REMEDIATION
	h.m = New(cfg2)
	h.poll(gpu1Lost, gpu2Pass)
	require.Len(t, h.batches, 4)
	for _, e := range h.batches[3] {
		assert.True(t, e.IsHealthy, "only startup baselines during the grace period")
	}

	h.now = h.now.Add(5 * time.Minute)
	h.poll(gpu1Lost, gpu2Pass)
	require.Len(t, h.batches, 5)
	require.Len(t, h.batches[4], 1)
	assert.Equal(t, DCGMGPUCollectionCheckName, h.batches[4][0].CheckName)
	assert.False(t, h.batches[4][0].IsHealthy)
	assert.Equal(t, pb.ProcessingStrategy_EXECUTE_REMEDIATION, h.batches[4][0].ProcessingStrategy)
	require.Contains(t, h.saved.DCGMGPUCollection, "GPU-1")

	// Restart back with STORE_ONLY: recovery must not request remediation.
	cfg3 := cfg2
	cfg3.SavedState = h.saved
	cfg3.DCGM.ProcessingStrategy = pb.ProcessingStrategy_STORE_ONLY
	h.m = New(cfg3)
	h.poll(
		dcgmResult("dcgm_health_row_remap_failure", "gpu", verdict.Pass, "GPU-1", "0000:1a:00.0"),
		gpu2Pass,
	)
	require.Len(t, h.batches, 6)

	var gpuRec *pb.HealthEvent
	for _, e := range h.batches[5] {
		assert.Equal(t, pb.ProcessingStrategy_STORE_ONLY, e.ProcessingStrategy)
		if e.CheckName == DCGMGPUCollectionCheckName {
			gpuRec = e
		}
	}

	require.NotNil(t, gpuRec)
	assert.True(t, gpuRec.IsHealthy)
	assert.Equal(t, h.batches[4][0].EntitiesImpacted, gpuRec.EntitiesImpacted)
	assert.Empty(t, h.saved.DCGMGPUCollection)
}

func TestDCGMIncompleteSnapshot_TruncationMissingUUIDAndUnownedErrorHoldRecoveries(t *testing.T) {
	h := newDCGMHarness(t, nil)

	// Poll 1: GPU-1 has active fault alongside an unowned error (so Poll 1 is incomplete
	// and never baselines); next complete PASS must still recover it cleanly.
	unowned := dcgmUnknownResult("dcgm_health_power_unreadable", "gpu", []string{dcgmSourceEntity}, "DCGM_ST_GENERIC_ERROR")
	h.poll(dcgmResult("dcgm_health_row_remap_failure", "gpu", verdict.Critical, "GPU-1", "0000:1a:00.0"), unowned)
	require.Len(t, h.batches, 1)

	// Truncation is a collection failure, just like any other UNKNOWN.
	trunc := dcgmUnknownResult(
		"dcgm_health_row_remap_failure", "gpu", []string{"GPU-1"},
		"measurement unavailable: DCGM health unavailable for GPU GPU-1 (PCI 0000:1a:00.0): DCGM may have omitted incidents at its limit, so a system with none is not known to be healthy",
	)
	h.poll(trunc)
	h.now = h.now.Add(6 * time.Minute)
	h.poll(trunc)
	require.Len(t, h.batches, 2)
	require.Len(t, h.batches[1], 1)
	assert.Equal(t, DCGMGPUCollectionCheckName, h.batches[1][0].CheckName)
	assert.True(t, h.batches[1][0].IsFatal)

	// Poll 3: unowned source failure alongside valid GPU-1 PASS -> holds recovery, no outage.
	passGPU1 := dcgmResult("dcgm_health_row_remap_failure", "gpu", verdict.Pass, "GPU-1", "0000:1a:00.0")
	h.poll(passGPU1, unowned)
	h.now = h.now.Add(6 * time.Minute)
	h.poll(passGPU1, unowned)
	assert.Len(t, h.batches, 2, "unowned error alongside valid GPU results must hold recovery without raising outage")

	// Truncation on a sibling check in the same category holds both watch and GPU collection recovery.
	gpuTrunc := dcgmUnknownResult("dcgm_health_power_unreadable", "gpu", []string{"GPU-1"}, "DCGM may have omitted incidents at its limit")
	h.poll(passGPU1, gpuTrunc)
	assert.Len(t, h.batches, 2, "truncation in same category on GPU-1 must hold watch recovery and GPU outage recovery")

	// An unidentified error holds watch recovery, not a successful named GPU's collection recovery.
	missingUUID := dcgmUnknownResult("dcgm_health_power_unreadable", "gpu", nil, "GPU UUID unavailable")
	h.poll(passGPU1, missingUUID)
	require.Len(t, h.batches, 3)
	require.Len(t, h.batches[2], 1)
	assert.Equal(t, DCGMGPUCollectionCheckName, h.batches[2][0].CheckName)
	assert.True(t, h.batches[2][0].IsHealthy)
	assert.Equal(t, h.batches[1][0].EntitiesImpacted, h.batches[2][0].EntitiesImpacted)

	// Poll 5: clean poll -> GPU-1 fault finally recovers even though Poll 1 was incomplete.
	h.poll(passGPU1)
	require.Len(t, h.batches, 4)
	require.Len(t, h.batches[3], 1)
	assert.True(t, h.batches[3][0].IsHealthy)
	assert.Equal(t, DCGMWatchMem, h.batches[3][0].CheckName)
}

func TestParseDCGMPolicy(t *testing.T) {
	for _, tt := range []struct {
		name       string
		suppressed []string
		overrides  map[string]string
		wantErr    string
	}{
		{
			name:       "valid entries including future DCGM_FR code and lowercase severity",
			suppressed: []string{"DCGM_FR_CLOCK_THROTTLE_POWER", "DCGM_FR_FUTURE_CODE:warn"},
			overrides: map[string]string{
				"DCGM_FR_NVLINK_DOWN":          "RESTART_VM",
				"DCGM_FR_NVLINK_DOWN:WARN":     "NONE",
				"DCGM_FR_FUTURE_CODE:FAIL":     "CONTACT_SUPPORT",
				"DCGM_FR_CORRUPT_INFOROM:WARN": "COMPONENT_RESET",
			},
		},
		{"missing prefix", []string{"PCI_REPLAY_RATE"}, nil, "must match DCGM_FR_<NAME>"},
		{"numeric suppression", []string{"999"}, nil, "must match DCGM_FR_<NAME>"},
		{"bad severity", []string{"DCGM_FR_NVLINK_DOWN:CRITICAL"}, nil, "must be WARN or FAIL"},
		{"numeric override", nil, map[string]string{"999": "NONE"}, "must match DCGM_FR_<NAME>"},
		{"UNKNOWN", nil, map[string]string{"DCGM_FR_NVLINK_DOWN": "UNKNOWN"}, "invalid dcgm.actionOverrides action"},
		{"CUSTOM", nil, map[string]string{"DCGM_FR_NVLINK_DOWN": "CUSTOM"}, "invalid dcgm.actionOverrides action"},
		{
			name: "duplicate canonical alias keys in overrides",
			overrides: map[string]string{
				"DCGM_FR_CLOCK_THROTTLE_POWER": "NONE",
				"DCGM_FR_CLOCKS_EVENT_POWER":   "CONTACT_SUPPORT",
			},
			wantErr: "duplicate dcgm.actionOverrides",
		},
		{
			name: "duplicate plain and :FAIL override keys",
			overrides: map[string]string{
				"DCGM_FR_NVLINK_DOWN":      "RESTART_VM",
				"DCGM_FR_NVLINK_DOWN:FAIL": "COMPONENT_RESET",
			},
			wantErr: "duplicate dcgm.actionOverrides",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			p, err := parseDCGMPolicy(tt.suppressed, tt.overrides)
			if tt.wantErr == "" {
				require.NoError(t, err)
				assert.NotNil(t, p)
			} else {
				require.ErrorContains(t, err, tt.wantErr)
			}
		})
	}
}

func TestNormalizeDCGMPCI(t *testing.T) {
	assert.Equal(t, "0000:1a:00.0", normalizeDCGMPCI("00000000:1A:00.0"))
	assert.Equal(t, "0000:1a:00.1", normalizeDCGMPCI("00000000:1A:00.1"))
	assert.Equal(t, "0000:1a:00.0", normalizeDCGMPCI("0000:1A:00.0"))
	assert.Equal(t, "00010000:1a:00.0", normalizeDCGMPCI("00010000:1A:00.0"))
	assert.Empty(t, normalizeDCGMPCI("  "))
}

func TestDCGMRecoveryPreservesExactPublishedEntities(t *testing.T) {
	t.Run("watch-wide recovery preserves exact published entity sets when PCI appears later", func(t *testing.T) {
		h := newDCGMHarness(t, nil)

		// Poll 1: fault published without PCI.
		h.poll(dcgmResult("dcgm_health_row_remap_failure", "gpu", verdict.Critical, "GPU-1", ""))
		require.Len(t, h.batches, 1)

		// Poll 2: PASS arrives WITH PCI -> watch-wide recovery must preserve [{GPU_UUID, GPU-1}].
		h.poll(dcgmResult("dcgm_health_row_remap_failure", "gpu", verdict.Pass, "GPU-1", "00000000:1A:00.0"))
		require.Len(t, h.batches, 2)
		require.Len(t, h.batches[1], 1)
		assert.True(t, h.batches[1][0].IsHealthy)
		assert.Equal(t, DCGMWatchMem, h.batches[1][0].CheckName)
		assert.Equal(t, []*pb.Entity{{EntityType: "GPU_UUID", EntityValue: "GPU-1"}}, h.batches[1][0].EntitiesImpacted)
	})

	t.Run("watch-wide recovery emits one healthy event per distinct published entity set", func(t *testing.T) {
		h := newDCGMHarness(t, nil)

		// Poll 1: row_remap_failure published without PCI.
		h.poll(
			dcgmResult("dcgm_health_row_remap_failure", "gpu", verdict.Critical, "GPU-1", ""),
			dcgmResult("dcgm_health_pending_row_remap", "gpu", verdict.Pass, "GPU-1", ""),
		)
		require.Len(t, h.batches, 1)

		// Poll 2: pending_row_remap published WITH PCI while row_remap_failure stays active.
		h.poll(
			dcgmResult("dcgm_health_row_remap_failure", "gpu", verdict.Critical, "GPU-1", "00000000:1A:00.0"),
			dcgmResult("dcgm_health_pending_row_remap", "gpu", verdict.Critical, "GPU-1", "00000000:1A:00.0"),
		)
		require.Len(t, h.batches, 2)

		// Poll 3: both clear -> two watch-wide recoveries covering both distinct entity sets.
		h.poll(
			dcgmResult("dcgm_health_row_remap_failure", "gpu", verdict.Pass, "GPU-1", "00000000:1A:00.0"),
			dcgmResult("dcgm_health_pending_row_remap", "gpu", verdict.Pass, "GPU-1", "00000000:1A:00.0"),
		)
		require.Len(t, h.batches, 3)
		require.Len(t, h.batches[2], 2)
		assert.Equal(t, []*pb.Entity{
			{EntityType: "PCI", EntityValue: "0000:1a:00.0"},
			{EntityType: "GPU_UUID", EntityValue: "GPU-1"},
		}, h.batches[2][0].EntitiesImpacted)
		assert.Equal(t, []*pb.Entity{{EntityType: "GPU_UUID", EntityValue: "GPU-1"}}, h.batches[2][1].EntitiesImpacted)
	})

	t.Run("escalation retains both published entity identities on recovery", func(t *testing.T) {
		h := newDCGMHarness(t, func(cfg *Config) {
			cfg.DCGM.Policy = mustDCGMPolicy(t, nil, map[string]string{"DCGM_FR_CORRUPT_INFOROM:WARN": "CONTACT_SUPPORT"})
		})

		h.poll(dcgmResult("dcgm_health_corrupt_inforom", "gpu", verdict.Warning, "GPU-1", ""))
		h.poll(dcgmResult("dcgm_health_corrupt_inforom", "gpu", verdict.Critical, "GPU-1", "0000:1a:00.0"))
		h.poll(dcgmResult("dcgm_health_corrupt_inforom", "gpu", verdict.Pass, "GPU-1", "0000:1a:00.0"))
		require.Len(t, h.batches, 3)

		require.Len(t, h.batches[2], 2)
		for i, e := range h.batches[2] {
			assert.Equal(t, DCGMWatchInforom, e.CheckName)
			assert.True(t, e.IsHealthy)
			assert.Empty(t, e.ErrorCode)
			assert.Len(t, e.EntitiesImpacted, i+1)
			assert.Equal(t, h.batches[i][0].EntitiesImpacted, e.EntitiesImpacted)
		}
	})
}

func TestDCGMConnectivityOutage_HoldsOnZeroEvaluatedGPUsAndHandsOffToCollectionFailure(t *testing.T) {
	t.Run("established-session timeout keeps active connectivity outage raised", func(t *testing.T) {
		h := newDCGMHarness(t, nil)

		busy := dcgmBusyResult("dcgm")
		h.poll(busy)
		h.now = h.now.Add(5 * time.Minute)
		h.poll(busy)
		require.True(t, h.saved.DCGMConnectivity)
		require.Len(t, h.batches, 1)

		h.now = h.now.Add(15 * time.Second)
		h.poll(
			dcgmUnknownResult("dcgm_health_row_remap_failure", "gpu", []string{dcgmSourceEntity}, "DCGM_ST_TIMEOUT"),
			dcgmUnknownResult("dcgm_health_row_remap_failure", "gpu", nil, "GPU UUID unavailable; DCGM_ST_TIMEOUT"),
		)
		assert.Len(t, h.batches, 1, "established-session timeout must not clear active connectivity outage")
		assert.True(t, h.saved.DCGMConnectivity)
		assert.Empty(t, h.saved.DCGMGPUCollection)
	})

	t.Run("all-GPU UNKNOWN reconnect holds connectivity until collection outage replaces it in one batch", func(t *testing.T) {
		h := newDCGMHarness(t, nil)

		busy := dcgmBusyResult("dcgm")
		h.poll(busy)
		h.now = h.now.Add(5 * time.Minute)
		h.poll(busy)
		require.True(t, h.saved.DCGMConnectivity)
		require.Len(t, h.batches, 1)

		lost := dcgmUnknownResult("dcgm_health_row_remap_failure", "gpu", []string{"GPU-1"}, "DCGM_ST_NVML_ERROR")
		h.now = h.now.Add(15 * time.Second)
		h.poll(lost)
		assert.Len(t, h.batches, 1, "active connectivity outage must hold while zero GPUs evaluate")
		assert.True(t, h.saved.DCGMConnectivity)

		h.now = h.now.Add(5 * time.Minute)
		h.poll(lost)
		require.Len(t, h.batches, 2)
		require.Len(t, h.batches[1], 2)
		assert.Equal(t, DCGMGPUCollectionCheckName, h.batches[1][0].CheckName)
		assert.False(t, h.batches[1][0].IsHealthy, "replacement collection failure must publish before connectivity recovery")
		assert.Equal(t, DCGMConnectivityCheckName, h.batches[1][1].CheckName)
		assert.True(t, h.batches[1][1].IsHealthy)
		assert.False(t, h.saved.DCGMConnectivity)
		assert.Contains(t, h.saved.DCGMGPUCollection, "GPU-1")
	})

	t.Run("UUID-less PASS does not raise connectivity outage", func(t *testing.T) {
		h := newDCGMHarness(t, nil)

		passNoUUID := verdict.Result{
			CheckID:  "dcgm_health_row_remap_failure",
			Category: "gpu",
			Severity: verdict.Pass,
		}
		h.poll(passNoUUID)
		h.now = h.now.Add(5 * time.Minute)
		h.poll(passNoUUID)
		assert.Empty(t, h.batches)
		assert.False(t, h.saved.DCGMConnectivity)
	})

	t.Run("connectivity recovery does not clear pre-existing unidentified GPU outage", func(t *testing.T) {
		h := newDCGMHarness(t, nil)
		pass := dcgmResult("dcgm_health_row_remap_failure", "gpu", verdict.Pass, "GPU-1", "00000000:1A:00.1")
		unknown := dcgmUnknownResult("dcgm_health_unknown_gpu", "gpu", nil, "no UUID")
		busy := dcgmBusyResult("dcgm")

		h.poll(pass)
		h.poll(unknown)
		h.now = h.now.Add(5 * time.Minute)
		h.poll(unknown)
		h.poll(busy)
		h.now = h.now.Add(5 * time.Minute)
		h.poll(busy)
		require.True(t, h.saved.DCGMConnectivity)
		require.Contains(t, h.saved.DCGMGPUCollection, "")

		h.poll(unknown)
		require.False(t, h.saved.DCGMConnectivity)
		require.Contains(t, h.saved.DCGMGPUCollection, "")

		h.poll(dcgmResult("dcgm_health_pci_replay_rate", "pcie", verdict.Info, "GPU-1", "0000:1a:00.1"))
		require.Contains(t, h.saved.DCGMGPUCollection, "", "warm-up alone cannot confirm collection")
		h.poll(pass)
		assert.Empty(t, h.saved.DCGMGPUCollection)
	})
}

func TestDCGMCollectionFailure_NodeRecoveryRequiresOneCompletePoll(t *testing.T) {
	pass := dcgmResult("dcgm_health_row_remap_failure", "gpu", verdict.Pass, "GPU-1", "0000:1a:00.0")
	other := dcgmResult("dcgm_health_row_remap_failure", "gpu", verdict.Pass, "GPU-2", "0000:1b:00.0")
	replacement := dcgmResult("dcgm_health_row_remap_failure", "gpu", verdict.Pass, "GPU-3", "0000:1c:00.0")
	unknown := dcgmUnknownResult("dcgm_health_pci_replay_rate", "pcie", nil, "no UUID")
	lost := dcgmUnknownResult("dcgm_health_pci_replay_rate", "pcie", []string{"GPU-1"}, "incomplete")
	unowned := dcgmUnknownResult("dcgm_health_unknown_gpu", "gpu", []string{dcgmSourceEntity}, "incomplete")
	infoWarmup := dcgmResult("dcgm_health_pci_replay_rate", "pcie", verdict.Info, "GPU-1", "0000:1a:00.0")
	emptyCatchAll := dcgmResult("dcgm_health_unknown_gpu", "gpu", verdict.Warning, "GPU-1", "0000:1a:00.0")
	skipped := pass
	skipped.Skipped = true

	for _, tc := range []struct {
		name          string
		results       []verdict.Result
		gpu1Recovered bool
	}{
		{"unseen replacement", []verdict.Result{other, replacement}, false},
		{"skipped GPU", []verdict.Result{skipped, other}, false},
		{"INFO warm-up only", []verdict.Result{infoWarmup, other}, false},
		{"catch-all WARNING without dcgm_unknown_codes", []verdict.Result{emptyCatchAll, other}, false},
		{"unowned error", []verdict.Result{pass, other, unowned}, false},
		{"unidentified GPU", []verdict.Result{pass, other, unknown}, true},
		{"mixed GPU result", []verdict.Result{pass, other, lost}, false},
		{"no connection", []verdict.Result{dcgmBusyResult("dcgm")}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newDCGMHarness(t, nil)

			h.poll(lost, unknown, unknown, other)
			h.now = h.now.Add(5 * time.Minute)
			h.poll(lost, unknown, unknown, other)
			require.Len(t, h.saved.DCGMGPUCollection, 2)
			require.Contains(t, h.saved.DCGMGPUCollection, "")
			require.Contains(t, h.saved.DCGMGPUCollection, "GPU-1")
			nodeGauge := metrics.DCGMActiveFaults.WithLabelValues(
				h.m.cfg.NodeName, DCGMGPUCollectionCheckName, "unknown", DCGMGPUCollectionErrorCode, "true", "EXECUTE_REMEDIATION",
			)
			assert.InDelta(t, 1, testutil.ToFloat64(nodeGauge), 0)

			cfg := h.m.cfg
			cfg.SavedState = h.saved
			h.m = New(cfg)
			h.poll(tc.results...)
			require.Contains(t, h.saved.DCGMGPUCollection, "", "the node-level failure must remain active")
			_, gpu1Open := h.saved.DCGMGPUCollection["GPU-1"]
			assert.Equal(t, tc.gpu1Recovered, !gpu1Open)

			for _, event := range h.events() {
				if event.CheckName == DCGMGPUCollectionCheckName && event.IsHealthy {
					require.NotEmpty(t, event.EntitiesImpacted, "partial data must never clear the entire check")
				}
			}

			// GPU-2 had no open fault. Recovery needs only the previously failed GPU.
			h.failing = true
			h.poll(pass)
			require.Contains(t, h.saved.DCGMGPUCollection, "")
			h.failing = false
			h.poll(pass)
			require.Empty(t, h.saved.DCGMGPUCollection)

			var nodeRecoveries int
			for _, event := range h.batches[len(h.batches)-1] {
				if event.CheckName == DCGMGPUCollectionCheckName && len(event.EntitiesImpacted) == 0 {
					assert.True(t, event.IsHealthy)
					assert.Empty(t, event.ErrorCode)
					assert.Equal(t, pb.RecommendedAction_NONE, event.RecommendedAction)
					nodeRecoveries++
				}
			}

			assert.Equal(t, 1, nodeRecoveries)
			assert.InDelta(t, 0, testutil.ToFloat64(nodeGauge), 0)
			before := len(h.batches)
			h.poll(pass)
			assert.Len(t, h.batches, before)
		})
	}
}

func TestDCGMOutages_StoreOnlyCheckpoint_PreservesOnlyOpenActionableScopes(t *testing.T) {
	h := newDCGMHarness(t, func(cfg *Config) {
		cfg.DCGM.ProcessingStrategy = pb.ProcessingStrategy_STORE_ONLY
		cfg.SavedState = statefile.State{
			DCGMConnectivity: true,
			DCGMGPUCollection: map[string]statefile.GPUOutageState{
				"GPU-1": {PCI: "0000:1a:00.1"},
			},
		}
	})

	h.now = h.now.Add(15 * time.Second)
	h.poll(dcgmUnknownResult("dcgm_health_unknown_gpu", "gpu", []string{dcgmSourceEntity}, "offline"), xidPass)
	require.NotZero(t, h.saved.XidLastToMicros)
	require.True(t, h.saved.DCGMConnectivity)
	require.Len(t, h.saved.DCGMGPUCollection, 1)
	require.Contains(t, h.saved.DCGMGPUCollection, "GPU-1")

	lost := dcgmUnknownResult("dcgm_health_unknown_gpu", "gpu", []string{"GPU-2"}, "unavailable")
	h.poll(lost)
	h.now = h.now.Add(5 * time.Minute)
	h.poll(lost)
	require.False(t, h.saved.DCGMConnectivity)
	require.Len(t, h.saved.DCGMGPUCollection, 1)
	require.Contains(t, h.saved.DCGMGPUCollection, "GPU-1")
	for _, event := range h.events() {
		assert.Equal(t, pb.ProcessingStrategy_STORE_ONLY, event.ProcessingStrategy)
	}

	cfg := h.m.cfg
	cfg.SavedState = h.saved
	cfg.DCGM.ProcessingStrategy = pb.ProcessingStrategy_EXECUTE_REMEDIATION
	h.m = New(cfg)
	gauge := metrics.DCGMActiveFaults.WithLabelValues(
		cfg.NodeName, DCGMGPUCollectionCheckName, "GPU-1", DCGMGPUCollectionErrorCode, "true", "EXECUTE_REMEDIATION",
	)
	assert.InDelta(t, 1, testutil.ToFloat64(gauge), 0)
	h.poll(dcgmResult("dcgm_health_unknown_gpu", "gpu", verdict.Pass, "GPU-1", ""))
	require.Empty(t, h.saved.DCGMGPUCollection)
	assert.InDelta(t, 0, testutil.ToFloat64(gauge), 0)

	var recoveries []*pb.HealthEvent
	for _, event := range h.batches[len(h.batches)-1] {
		if event.CheckName == DCGMGPUCollectionCheckName {
			recoveries = append(recoveries, event)
		}
	}

	require.Len(t, recoveries, 1)
	assert.True(t, recoveries[0].IsHealthy)
	assert.Equal(t, pb.ProcessingStrategy_EXECUTE_REMEDIATION, recoveries[0].ProcessingStrategy)
	assert.Equal(t, []*pb.Entity{
		{EntityType: "PCI", EntityValue: "0000:1a:00.1"},
		{EntityType: "GPU_UUID", EntityValue: "GPU-1"},
	}, recoveries[0].EntitiesImpacted)
}

func TestDCGMOutages_SurviveNodeReboot(t *testing.T) {
	savedAtBoot0 := func(ts time.Time) statefile.State {
		return statefile.State{
			BootID:           "boot-0",
			XidLastToMicros:  ts.UnixMicro(),
			DCGMConnectivity: true,
			DCGMGPUCollection: map[string]statefile.GPUOutageState{
				"GPU-1": {PCI: "0000:1a:00.1"},
			},
		}
	}

	for _, tc := range []struct {
		name        string
		xidEnabled  bool
		dcgmEnabled bool
	}{
		{"dcgm only", false, true},
		{"xid and dcgm", true, true},
		{"xid only carries over saved dcgm outages", true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newDCGMHarness(t, func(cfg *Config) {
				cfg.BootID = "boot-1"
				cfg.Xid.Enabled = tc.xidEnabled
				cfg.DCGM.Enabled = tc.dcgmEnabled
				cfg.SavedState = savedAtBoot0(time.Unix(1_900, 0))
			})

			connGauge := metrics.DCGMActiveFaults.WithLabelValues(
				h.m.cfg.NodeName, DCGMConnectivityCheckName, "", DCGMConnectivityErrorCode, "true", "EXECUTE_REMEDIATION",
			)
			gpuGauge := metrics.DCGMActiveFaults.WithLabelValues(
				h.m.cfg.NodeName, DCGMGPUCollectionCheckName, "GPU-1", DCGMGPUCollectionErrorCode, "true", "EXECUTE_REMEDIATION",
			)

			// First poll after reboot while DCGM is still down: Xid clears on reboot
			// (when enabled), bootID advances, saved DCGM outages stay raised without
			// emitting duplicate unhealthy events.
			h.now = h.now.Add(15 * time.Second)
			h.poll(dcgmBusyResult("dcgm"))

			require.Equal(t, "boot-1", h.saved.BootID)
			require.True(t, h.saved.DCGMConnectivity)
			require.Equal(t, statefile.GPUOutageState{PCI: "0000:1a:00.1"}, h.saved.DCGMGPUCollection["GPU-1"])

			if tc.xidEnabled {
				require.Len(t, h.batches, 1)
				assert.Equal(t, XidCheckName, h.batches[0][0].CheckName)
				assert.True(t, h.batches[0][0].IsHealthy)
			} else {
				assert.Empty(t, h.batches)
			}

			if !tc.dcgmEnabled {
				return
			}

			assert.InDelta(t, 1, testutil.ToFloat64(connGauge), 0)
			assert.InDelta(t, 1, testutil.ToFloat64(gpuGauge), 0)

			// Once DCGM recovers on the new boot, both saved outages emit healthy
			// recoveries (preserving saved PCI+UUID) and clear state.json.
			h.now = h.now.Add(15 * time.Second)
			h.poll(dcgmResult("dcgm_health_row_remap_failure", "gpu", verdict.Pass, "GPU-1", "0000:1a:00.1"))

			require.False(t, h.saved.DCGMConnectivity)
			require.Empty(t, h.saved.DCGMGPUCollection)
			assert.InDelta(t, 0, testutil.ToFloat64(connGauge), 0)
			assert.InDelta(t, 0, testutil.ToFloat64(gpuGauge), 0)

			lastBatch := h.batches[len(h.batches)-1]
			recovered := map[string]*pb.HealthEvent{}

			for _, e := range lastBatch {
				if e.IsHealthy {
					recovered[e.CheckName] = e
				}
			}

			require.Contains(t, recovered, DCGMConnectivityCheckName)
			require.Contains(t, recovered, DCGMGPUCollectionCheckName)
			assert.Equal(t, []*pb.Entity{
				{EntityType: "PCI", EntityValue: "0000:1a:00.1"},
				{EntityType: "GPU_UUID", EntityValue: "GPU-1"},
			}, recovered[DCGMGPUCollectionCheckName].EntitiesImpacted)
		})
	}
}

func TestDCGMArchSkips(t *testing.T) {
	archSkip := verdict.Result{
		CheckID:    "dcgm_health_nvlink_down_shared_fabric",
		Category:   "nvlink",
		Skipped:    true,
		SkipReason: verdict.SkipReasonArchUnsupported,
	}

	// An opposite-fabric NVLink skip on a supported GPU must not hide a DCGM outage.
	mem := verdict.Result{
		CheckID: "dcgm_health_row_remap_failure", Category: "gpu", Skipped: true, SkipReason: verdict.SkipReasonArchUnsupported,
	}
	disabled := mem
	disabled.SkipReason = verdict.SkipReasonCheckDisabled
	otherSkip := mem
	otherSkip.SkipReason = "SENSOR_MISSING"

	for _, tc := range []struct {
		name   string
		v      verdict.Verdict
		outage bool
	}{
		{"unsupported only", verdict.Verdict{Skipped: []verdict.Result{archSkip, mem}}, false},
		{"disabled only", verdict.Verdict{Skipped: []verdict.Result{disabled}}, false},
		{"disabled plus opposite-fabric arch skip", verdict.Verdict{Skipped: []verdict.Result{archSkip, disabled}}, false},
		{"other skip reason raises outage", verdict.Verdict{Skipped: []verdict.Result{archSkip, otherSkip}}, true},
		{"disabled plus other skip reason raises outage", verdict.Verdict{Skipped: []verdict.Result{disabled, otherSkip}}, true},
		{"busy with arch skip", verdict.Verdict{Skipped: []verdict.Result{archSkip}, Results: []verdict.Result{dcgmBusyResult("dcgm")}}, true},
		{"busy with disabled skip", verdict.Verdict{Skipped: []verdict.Result{disabled}, Results: []verdict.Result{dcgmBusyResult("dcgm")}}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newDCGMHarness(t, nil)
			h.pollVerdicts(&tc.v)
			h.now = h.now.Add(5 * time.Minute)
			h.pollVerdicts(&tc.v)
			if !tc.outage {
				assert.Empty(t, h.batches)

				return
			}

			events := h.events()
			require.Len(t, events, 1)
			assert.Equal(t, DCGMConnectivityCheckName, events[0].CheckName)
			assert.False(t, events[0].IsHealthy)
		})
	}

	for _, sc := range []struct {
		name string
		skip verdict.Result
	}{
		{"arch skip alongside evaluated DCGM fault and recovery publishes normally", archSkip},
		{"disabled skip alongside evaluated DCGM fault and recovery publishes normally", disabled},
	} {
		t.Run(sc.name, func(t *testing.T) {
			h := newDCGMHarness(t, nil)

			h.pollVerdicts(&verdict.Verdict{
				Results: []verdict.Result{dcgmResult("dcgm_health_row_remap_failure", "gpu", verdict.Critical, "GPU-1", "0000:1a:00.0")},
				Skipped: []verdict.Result{sc.skip},
			})
			require.Len(t, h.batches, 1)
			assert.Equal(t, DCGMWatchMem, h.batches[0][0].CheckName)
			assert.False(t, h.batches[0][0].IsHealthy)

			h.pollVerdicts(&verdict.Verdict{
				Results: []verdict.Result{dcgmResult("dcgm_health_row_remap_failure", "gpu", verdict.Pass, "GPU-1", "0000:1a:00.0")},
				Skipped: []verdict.Result{sc.skip},
			})
			require.Len(t, h.batches, 2)
			assert.Equal(t, DCGMWatchMem, h.batches[1][0].CheckName)
			assert.True(t, h.batches[1][0].IsHealthy)
		})
	}
}

func TestUpgradeClearsDisabledGPUCollectionFailure(t *testing.T) {
	h := newDCGMHarness(t, func(cfg *Config) {
		cfg.DCGM.Enabled = false
		cfg.SavedState = statefile.State{CollectionRaised: []string{"gpu"}}
	})

	h.poll(collectionResultIn(collectionSourceBusy, "node", verdict.Unknown, "retry_collection"))
	assert.Empty(t, h.batches, "collection_source_busy must not clear persisted NVHVGPUCollectionFailure")

	disabled := []verdict.Result{
		{CheckID: "gpu_average_power_draw", Category: "gpu", Skipped: true, SkipReason: verdict.SkipReasonCheckDisabled},
		{CheckID: "gpu_performance_state", Category: "gpu", Skipped: true, SkipReason: verdict.SkipReasonCheckDisabled},
	}
	unknown := verdict.Result{CheckID: "gpu_other_check", Category: "gpu", Severity: verdict.Unknown}
	h.pollVerdicts(&verdict.Verdict{Results: []verdict.Result{xidPass, unknown}, Skipped: disabled})
	assert.Empty(t, h.batches, "plain UNKNOWN non-DCGM check in the category must hold disabled-category recovery")

	h.pollVerdicts(&verdict.Verdict{Results: []verdict.Result{xidPass}, Skipped: disabled})
	require.Len(t, h.batches, 1)
	require.Len(t, h.batches[0], 1)
	assert.Equal(t, "NVHVGPUCollectionFailure", h.batches[0][0].CheckName)
	assert.True(t, h.batches[0][0].IsHealthy)
	assert.Empty(t, h.saved.CollectionRaised)

	// When a replacement DCGM fault publishes alongside disabled-category recovery,
	// failed fault publish must hold recovery and successful retry publishes fault first.
	h2 := newDCGMHarness(t, func(cfg *Config) {
		cfg.SavedState = statefile.State{CollectionRaised: []string{"gpu"}}
	})
	dcgmFault := dcgmResult("dcgm_health_nvlink_down", "nvlink", verdict.Critical, "GPU-1", "0000:1a:00.0")
	replacement := &verdict.Verdict{Results: []verdict.Result{dcgmFault}, Skipped: disabled}
	h2.failing = true
	h2.pollVerdicts(replacement)
	assert.Empty(t, h2.batches, "disabled-category recovery must not publish before replacement faults succeed")

	h2.failing = false
	h2.pollVerdicts(replacement)
	require.Len(t, h2.batches, 2)
	assert.Equal(t, DCGMWatchNvlink, h2.batches[0][0].CheckName)
	assert.False(t, h2.batches[0][0].IsHealthy)
	assert.Equal(t, "NVHVGPUCollectionFailure", h2.batches[1][0].CheckName)
	assert.True(t, h2.batches[1][0].IsHealthy)
}

func TestDCGMMissingUUIDCriticalFallsBackComponentResetToRestartVM(t *testing.T) {
	h := newDCGMHarness(t, func(cfg *Config) {
		cfg.DCGM.Policy = mustDCGMPolicy(t, nil, map[string]string{
			"DCGM_FR_CORRUPT_INFOROM:WARN": "COMPONENT_RESET",
		})
	})

	perCode := dcgmResult("dcgm_health_row_remap_failure", "gpu", verdict.Critical, "", "00000000:1A:00.0")
	overridden := dcgmResult("dcgm_health_corrupt_inforom", "gpu", verdict.Warning, "", "00000000:1A:00.0")

	errCounter := metrics.DCGMGPUCollectionErrors.WithLabelValues(h.m.cfg.NodeName, dcgmUnknownGPULabel)
	before := testutil.ToFloat64(errCounter)

	h.poll(perCode, overridden)
	require.Len(t, h.batches, 1)
	assert.InDelta(t, before+1, testutil.ToFloat64(errCounter), 0)

	var codes []string
	for _, e := range h.batches[0] {
		require.False(t, e.IsHealthy)
		assert.Equal(t, pb.RecommendedAction_RESTART_VM, e.RecommendedAction)
		assert.True(t, e.IsFatal)
		assert.Equal(t, []*pb.Entity{{EntityType: "PCI", EntityValue: "0000:1a:00.0"}}, e.EntitiesImpacted)
		require.Len(t, e.ErrorCode, 1)
		codes = append(codes, e.ErrorCode[0])
	}

	assert.ElementsMatch(t, []string{"DCGM_FR_ROW_REMAP_FAILURE", "DCGM_FR_CORRUPT_INFOROM"}, codes)

	// Re-polling the same missing-UUID faults does not duplicate events.
	h.poll(perCode, overridden)
	assert.Len(t, h.batches, 1)
}

func TestDCGMGuardProtection_BusyFilterTruncationAndTimerResets(t *testing.T) {
	t.Run("non-DCGM collection_source_busy still triggers NVHVNODECollectionFailure while DCGM is enabled", func(t *testing.T) {
		h := newDCGMHarness(t, nil)

		journalBusy := dcgmBusyResult("journal")
		h.poll(journalBusy)
		h.now = h.now.Add(5 * time.Minute)
		h.poll(journalBusy)

		checks := map[string]bool{}
		for _, e := range h.events() {
			checks[e.CheckName] = true
		}

		assert.True(t, checks["NVHVNODECollectionFailure"], "non-DCGM busy source must reach generic collection tracker")
		assert.True(t, checks[DCGMConnectivityCheckName], "zero dcgm_health results also advances connectivity outage")
	})

	for _, tc := range []struct {
		name     string
		entities []string
		check    string
	}{
		{"connectivity", []string{dcgmSourceEntity}, DCGMConnectivityCheckName},
		{"per-GPU", []string{"GPU-1"}, DCGMGPUCollectionCheckName},
		{"unidentified GPU", nil, DCGMGPUCollectionCheckName},
	} {
		t.Run(tc.name+" timer follows observations, not publication", func(t *testing.T) {
			h := newDCGMHarness(t, nil)
			clean := dcgmResult("dcgm_health_row_remap_failure", "gpu", verdict.Pass, "GPU-1", "0000:1a:00.0")
			failure := dcgmUnknownResult(clean.CheckID, "gpu", tc.entities, "unavailable")
			warning := result("pcie_link_width", verdict.Warning, "GPU-2")
			h.poll(clean)
			require.Len(t, h.batches, 1)

			// A clean poll interrupts the outage even if another check cannot publish.
			h.poll(failure)
			h.now = h.now.Add(3 * time.Minute)
			h.failing = true
			h.poll(clean, warning)
			h.failing = false
			h.now = h.now.Add(15 * time.Second)
			h.poll(failure)
			h.now = h.now.Add(3 * time.Minute)
			h.poll(failure)
			require.Len(t, h.batches, 1, "two short outages must not add up")

			// A failed batch must not delay the start of the next outage either.
			h.poll(clean)
			h.failing = true
			h.poll(failure, warning)
			h.now = h.now.Add(5 * time.Minute)
			h.poll(failure)
			assert.False(t, h.saved.DCGMConnectivity)
			assert.Empty(t, h.saved.DCGMGPUCollection)
			h.failing = false
			h.poll(failure)
			require.Len(t, h.batches, 2)
			require.Len(t, h.batches[1], 1)
			ev := h.batches[1][0]
			assert.Equal(t, tc.check, ev.CheckName)
			assert.False(t, ev.IsHealthy)
			assert.Equal(t, "true", ev.Metadata[model.MetadataForcePublish])
		})
	}

	t.Run("disabled DCGM mode preserves saved DCGM outages when saving Xid window", func(t *testing.T) {
		savedIn := statefile.State{
			DCGMConnectivity: true,
			DCGMGPUCollection: map[string]statefile.GPUOutageState{
				"GPU-1": {PCI: "0000:1a:00.0"},
			},
			DCGMInventory:    map[string]string{"GPU-1": "0000:1a:00.0"},
			DCGMReplacedGPUs: map[string]string{"GPU-0": "0000:1a:00.0"},
			DCGMWatchFaults:  memFaultOf("GPU-0", "0000:1a:00.0"),
		}
		h := newDCGMHarness(t, func(cfg *Config) {
			cfg.DCGM.Enabled = false
			cfg.SavedState = savedIn
		})

		h.now = h.now.Add(15 * time.Second)
		h.poll(xidPass)

		assert.True(t, h.saved.DCGMConnectivity)
		assert.Equal(t, savedIn.DCGMGPUCollection, h.saved.DCGMGPUCollection)
		assert.Equal(t, savedIn.DCGMInventory, h.saved.DCGMInventory)
		assert.Equal(t, savedIn.DCGMReplacedGPUs, h.saved.DCGMReplacedGPUs)
		assert.Equal(t, savedIn.DCGMWatchFaults, h.saved.DCGMWatchFaults)
	})
}

func TestFeatureModeMatrix_XidAndDCGMCombinations(t *testing.T) {
	xidFault := xidResult("gpu_xid_48", verdict.Critical, xidLine(48, 1))
	dcgmFault := dcgmResult("dcgm_health_row_remap_failure", "gpu", verdict.Critical, gpu1, "00000000:1B:00.0")
	dcgmPass := dcgmResult("dcgm_health_row_remap_failure", "gpu", verdict.Pass, gpu1, "00000000:1B:00.0")
	genericFault := withAction(result("pcie_link_width", verdict.Critical, gpu1), "drain", "service_required")

	for _, tc := range []struct {
		name        string
		xidEnabled  bool
		dcgmEnabled bool
	}{
		{"neither enabled", false, false},
		{"Xid only", true, false},
		{"DCGM only", false, true},
		{"both enabled", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newDCGMHarness(t, func(cfg *Config) {
				cfg.Xid.Enabled = tc.xidEnabled
				cfg.Xid.ProcessingStrategy = pb.ProcessingStrategy_STORE_ONLY
				cfg.DCGM.Enabled = tc.dcgmEnabled
				cfg.DCGM.ProcessingStrategy = pb.ProcessingStrategy_EXECUTE_REMEDIATION
				if !tc.xidEnabled {
					// DCGM-only and neither-enabled must work even without a GPU reset reader.
					cfg.Xid.Resets = nil
				}
			})
			h.gpus = []gpumetadata.GPU{{UUID: gpu1, PCI: bus1}}

			// Poll 1: Xid fault + DCGM fault + non-DCGM generic check.
			h.pollXid(xidFault, dcgmFault, genericFault)
			assert.Equal(t, h.now.UnixMicro(), h.saved.XidLastToMicros, "Xid window advances in every mode")

			byCheck := map[string]*pb.HealthEvent{}
			for _, e := range h.events() {
				byCheck[e.CheckName] = e
			}

			require.Contains(t, byCheck, "NVHVPcieLinkWidth", "generic checks work in every mode")
			assert.Equal(t, pb.ProcessingStrategy_STORE_ONLY, byCheck["NVHVPcieLinkWidth"].ProcessingStrategy)

			if tc.xidEnabled {
				require.Contains(t, byCheck, XidCheckName)
				assert.False(t, byCheck[XidCheckName].IsHealthy)
				assert.Equal(t, pb.ProcessingStrategy_STORE_ONLY, byCheck[XidCheckName].ProcessingStrategy)
			} else {
				assert.NotContains(t, byCheck, XidCheckName)
			}

			if tc.dcgmEnabled {
				require.Contains(t, byCheck, DCGMWatchMem)
				assert.False(t, byCheck[DCGMWatchMem].IsHealthy)
				assert.Equal(t, pb.ProcessingStrategy_EXECUTE_REMEDIATION, byCheck[DCGMWatchMem].ProcessingStrategy)
			} else {
				assert.NotContains(t, byCheck, DCGMWatchMem)
				assert.NotContains(t, byCheck, DCGMConnectivityCheckName)
			}

			// Poll 2: DCGM clears AND GPU reset recovers Xid; each emits recovery only when enabled.
			resetTime := h.now.Add(5 * time.Second)
			h.resets = []gpureset.Reset{{UUID: gpu1, Time: resetTime, Success: true}}
			before := len(h.events())
			h.pollXid(xidPass, dcgmPass)

			recovered := map[string]*pb.HealthEvent{}
			for _, e := range h.events()[before:] {
				assert.True(t, e.IsHealthy, e.CheckName)
				recovered[e.CheckName] = e
			}

			require.Equal(t, tc.xidEnabled, recovered[XidCheckName] != nil)
			require.Equal(t, tc.dcgmEnabled, recovered[DCGMWatchMem] != nil)
			if tc.xidEnabled {
				assert.Equal(t, pb.ProcessingStrategy_STORE_ONLY, recovered[XidCheckName].ProcessingStrategy)
			}
			if tc.dcgmEnabled {
				assert.Equal(t, pb.ProcessingStrategy_EXECUTE_REMEDIATION, recovered[DCGMWatchMem].ProcessingStrategy)
			} else {
				// Disabled DCGM must also ignore dcgm_health_* UNKNOWNs (no generic collection failure).
				dcgmErr := dcgmUnknownResult("dcgm_health_pci_replay_rate", "pcie", []string{dcgmSourceEntity}, "no hostengine")
				beforeErr := len(h.batches)
				h.poll(dcgmErr, xidPass)
				h.now = h.now.Add(6 * time.Minute)
				h.poll(dcgmErr, xidPass)
				assert.Len(t, h.batches, beforeErr)
			}

			// NVHVUnreachable always uses top-level processingStrategy (STORE_ONLY).
			beforeFail := len(h.batches)
			h.fail()
			h.now = h.now.Add(6 * time.Minute)
			h.fail()
			require.Len(t, h.batches, beforeFail+1)
			assert.Equal(t, UnreachableCheckName, h.batches[beforeFail][0].CheckName)
			assert.Equal(t, pb.ProcessingStrategy_STORE_ONLY, h.batches[beforeFail][0].ProcessingStrategy)
		})
	}
}

func TestDCGMSourceFailure_ScopedPerCategory(t *testing.T) {
	h := newDCGMHarness(t, nil)

	nvlinkUnowned := dcgmUnknownResult(
		"dcgm_health_nvlink_down", "nvlink", []string{dcgmSourceEntity}, "DCGM_ST_NOT_SUPPORTED",
	)
	memFault := dcgmResult("dcgm_health_row_remap_failure", "gpu", verdict.Critical, "GPU-1", "0000:1a:00.0")
	memPass := dcgmResult("dcgm_health_row_remap_failure", "gpu", verdict.Pass, "GPU-1", "0000:1a:00.0")
	pciePass := dcgmResult("dcgm_health_pci_replay_rate", "pcie", verdict.Pass, "GPU-1", "0000:1a:00.0")
	nvlinkFault := dcgmResult("dcgm_health_nvlink_down", "nvlink", verdict.Critical, "GPU-1", "0000:1a:00.0")
	nvlinkPass := dcgmResult("dcgm_health_nvlink_down", "nvlink", verdict.Pass, "GPU-1", "0000:1a:00.0")

	// Poll 1: nvlink has a real unowned error; pcie still baselines, mem and nvlink raise faults.
	h.poll(memFault, pciePass, nvlinkFault, nvlinkUnowned)
	require.Len(t, h.batches, 1)

	byCheck := map[string]*pb.HealthEvent{}
	for _, e := range h.batches[0] {
		byCheck[e.CheckName] = e
	}

	require.Contains(t, byCheck, DCGMWatchPcie)
	assert.True(t, byCheck[DCGMWatchPcie].IsHealthy, "pcie baseline must not be blocked by nvlink source failure")
	require.Contains(t, byCheck, DCGMWatchMem)
	assert.False(t, byCheck[DCGMWatchMem].IsHealthy)
	require.Contains(t, byCheck, DCGMWatchNvlink)
	assert.False(t, byCheck[DCGMWatchNvlink].IsHealthy)

	// Poll 2: mem and nvlink both PASS while nvlink still has a real source error.
	// mem must recover; nvlink must hold recovery.
	h.poll(memPass, pciePass, nvlinkPass, nvlinkUnowned)
	require.Len(t, h.batches, 2)
	require.Len(t, h.batches[1], 1)
	assert.Equal(t, DCGMWatchMem, h.batches[1][0].CheckName)
	assert.True(t, h.batches[1][0].IsHealthy)

	// Poll 3: uncategorized source error fails closed across all categories (holds nvlink recovery).
	uncatUnowned := dcgmUnknownResult("dcgm_health_unknown_gpu", "", []string{dcgmSourceEntity}, "DCGM_ST_GENERIC_ERROR")
	h.poll(memPass, pciePass, nvlinkPass, uncatUnowned)
	assert.Len(t, h.batches, 2, "uncategorized source failure must fail closed")

	// Poll 4: nvlink source error clears -> nvlink recovers.
	h.poll(memPass, pciePass, nvlinkPass)
	require.Len(t, h.batches, 3)
	require.Len(t, h.batches[2], 1)
	assert.Equal(t, DCGMWatchNvlink, h.batches[2][0].CheckName)
	assert.True(t, h.batches[2][0].IsHealthy)
}

func TestDCGMLegacyIMEXSourceFailure_FilteredAndFailClosed(t *testing.T) {
	imexMsg := "measurement unavailable: DCGM health incomplete for nvlink: " +
		"DCGM reported a fault on a non-GPU entity: IMEX daemon status is -3 (not READY) " +
		"Check IMEX installation, configuration, domain and daemon status, and network connectivity."

	t.Run("filters idle DRA IMEX source failure and preserves real nvlink and gpu recovery", func(t *testing.T) {
		h := newDCGMHarness(t, nil)
		node := "dcgm-node-" + t.Name()

		imexDown := dcgmUnknownResult("dcgm_health_nvlink_down_shared_fabric", "nvlink", []string{dcgmSourceEntity}, imexMsg)
		imexCRC := dcgmUnknownResult("dcgm_health_nvlink_crc_error_threshold_shared_fabric", "nvlink", []string{dcgmSourceEntity}, imexMsg)
		imexUnknown := dcgmUnknownResult("dcgm_health_unknown_nvlink", "nvlink", []string{dcgmSourceEntity}, imexMsg)

		memPass := dcgmResult("dcgm_health_row_remap_failure", "gpu", verdict.Pass, "GPU-1", "0000:89:00.0")
		pciePass := dcgmResult("dcgm_health_pci_replay_rate", "pcie", verdict.Pass, "GPU-1", "0000:89:00.0")
		nvlinkPass := dcgmResult("dcgm_health_nvlink_down_shared_fabric", "nvlink", verdict.Pass, "GPU-1", "0000:89:00.0")

		// Poll 1: all watches including NVHVGpuNvlinkWatch baseline cleanly despite non-GPU IMEX.
		h.poll(memPass, pciePass, nvlinkPass, imexDown, imexCRC, imexUnknown)
		require.Len(t, h.batches, 1)

		checks := map[string]bool{}
		for _, e := range h.batches[0] {
			assert.True(t, e.IsHealthy)
			checks[e.CheckName] = true
		}

		assert.True(t, checks[DCGMWatchMem])
		assert.True(t, checks[DCGMWatchPcie])
		assert.True(t, checks[DCGMWatchNvlink])
		assert.True(t, checks[DCGMConnectivityCheckName])
		assert.InDelta(t, 1.0, testutil.ToFloat64(metrics.DCGMSuppressedIncidents.WithLabelValues(node, dcgmIMEXUnhealthyCode)), 0.001,
			"multiple nvlink checks sharing one IMEX source error must increment suppressed counter once per poll")
		assert.Zero(t, testutil.ToFloat64(metrics.DCGMGPUCollectionErrors.WithLabelValues(node, dcgmUnknownGPULabel)))

		// Poll 2 & 3: real GPU-1 NVLink fault still fires and recovers cleanly alongside idle IMEX.
		nvlinkFault := dcgmResult("dcgm_health_nvlink_down_shared_fabric", "nvlink", verdict.Critical, "GPU-1", "0000:89:00.0")
		h.poll(memPass, pciePass, nvlinkFault, imexDown, imexCRC, imexUnknown)
		require.Len(t, h.batches, 2)
		require.Len(t, h.batches[1], 1)
		assert.Equal(t, DCGMWatchNvlink, h.batches[1][0].CheckName)
		assert.False(t, h.batches[1][0].IsHealthy)

		h.poll(memPass, pciePass, nvlinkPass, imexDown, imexCRC, imexUnknown)
		require.Len(t, h.batches, 3)
		require.Len(t, h.batches[2], 1)
		assert.Equal(t, DCGMWatchNvlink, h.batches[2][0].CheckName)
		assert.True(t, h.batches[2][0].IsHealthy)

		// Per-GPU collection failure also recovers cleanly alongside idle IMEX.
		gpu1Err := dcgmUnknownResult("dcgm_health_row_remap_failure", "gpu", []string{"GPU-1"}, "DCGM_ST_NVML_ERROR")
		h.poll(gpu1Err, pciePass, nvlinkPass, imexDown)
		h.now = h.now.Add(6 * time.Minute)
		h.poll(gpu1Err, pciePass, nvlinkPass, imexDown)
		require.Len(t, h.batches, 4)
		assert.Equal(t, DCGMGPUCollectionCheckName, h.batches[3][0].CheckName)
		assert.False(t, h.batches[3][0].IsHealthy)

		h.poll(memPass, pciePass, nvlinkPass, imexDown)
		require.Len(t, h.batches, 5)
		require.Len(t, h.batches[4], 1)
		assert.Equal(t, DCGMGPUCollectionCheckName, h.batches[4][0].CheckName)
		assert.True(t, h.batches[4][0].IsHealthy)
	})

	t.Run("fails closed on mixed or non-IMEX source failures", func(t *testing.T) {
		for _, tc := range []struct {
			name     string
			category string
			msg      string
		}{
			{
				name:     "mixed IMEX and real nvlink system error",
				category: "nvlink",
				msg:      imexMsg + "; nvlink: HealthCheck: DCGM_ST_TIMEOUT",
			},
			{
				name:     "non-IMEX non-GPU fault in nvlink",
				category: "nvlink",
				msg:      "measurement unavailable: DCGM health incomplete for nvlink: DCGM reported a fault on a non-GPU entity: NVSwitch unreachable",
			},
			{
				name:     "IMEX text in gpu category",
				category: "gpu",
				msg:      "measurement unavailable: DCGM health incomplete for power: DCGM reported a fault on a non-GPU entity: IMEX domain down",
			},
			{
				name:     "collection timeout without incomplete prefix",
				category: "nvlink",
				msg:      "measurement unavailable: DCGM health collection failed: HealthCheck: DCGM_ST_TIMEOUT",
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				assert.False(t, isLegacyIMEXSourceFailure(tc.category, []string{tc.msg}))
			})
		}
	})
}

func TestDCGMCollectionTimerResetsAndCategoryRecovery_DuringUnrelatedSourceFailure(t *testing.T) {
	h := newDCGMHarness(t, nil)

	nvlinkUnowned := dcgmUnknownResult(
		"dcgm_health_nvlink_down", "nvlink", []string{dcgmSourceEntity}, "DCGM_ST_NOT_SUPPORTED",
	)
	gpu1Err := dcgmUnknownResult("dcgm_health_row_remap_failure", "gpu", []string{"GPU-1"}, "DCGM_ST_NVML_ERROR")
	gpu1Pass := dcgmResult("dcgm_health_row_remap_failure", "gpu", verdict.Pass, "GPU-1", "0000:1a:00.0")
	pciePass := dcgmResult("dcgm_health_pci_replay_rate", "pcie", verdict.Pass, "GPU-1", "0000:1a:00.0")

	// Transient GPU-1 UNKNOWN at t=0, followed by clean poll while nvlink has an unowned error.
	// The unraised timer must reset so another single blip >5m later does not raise a fatal outage.
	h.poll(gpu1Err, pciePass, nvlinkUnowned)
	require.Len(t, h.batches, 1) // connectivity + pcie baseline

	h.now = h.now.Add(15 * time.Second)
	h.poll(gpu1Pass, pciePass, nvlinkUnowned)
	require.Len(t, h.batches, 2) // mem baseline

	h.now = h.now.Add(6 * time.Minute)
	h.poll(gpu1Err, pciePass, nvlinkUnowned)
	assert.Len(t, h.batches, 2, "reset unraised timer must not fire on isolated glitches >5m apart")

	// Sustained gpu-category outage raises, then recovers even while nvlink still has an unowned error.
	h.now = h.now.Add(6 * time.Minute)
	h.poll(gpu1Err, pciePass, nvlinkUnowned)
	require.Len(t, h.batches, 3)
	require.Len(t, h.batches[2], 1)
	assert.Equal(t, DCGMGPUCollectionCheckName, h.batches[2][0].CheckName)
	assert.False(t, h.batches[2][0].IsHealthy)

	h.poll(gpu1Pass, pciePass, nvlinkUnowned)
	require.Len(t, h.batches, 4)
	require.Len(t, h.batches[3], 1)
	assert.Equal(t, DCGMGPUCollectionCheckName, h.batches[3][0].CheckName)
	assert.True(t, h.batches[3][0].IsHealthy)
}

func TestDCGMGPUFailure_ScopedPerCategoryInPlanWatches(t *testing.T) {
	h := newDCGMHarness(t, nil)

	pcieFault := dcgmResult("dcgm_health_pci_replay_rate", "pcie", verdict.Critical, "GPU-1", "0000:1a:00.0")
	pciePass := dcgmResult("dcgm_health_pci_replay_rate", "pcie", verdict.Pass, "GPU-1", "0000:1a:00.0")
	memFault := dcgmResult("dcgm_health_row_remap_failure", "gpu", verdict.Critical, "GPU-1", "0000:1a:00.0")
	memPass := dcgmResult("dcgm_health_row_remap_failure", "gpu", verdict.Pass, "GPU-1", "0000:1a:00.0")
	gpuDriverErr := dcgmUnknownResult("dcgm_health_gpu_recovery_reset", "gpu", []string{"GPU-1"}, "DCGM_ST_NOT_SUPPORTED")

	h.poll(pcieFault, memFault)
	require.Len(t, h.batches, 1)

	// GPU-1 driver (gpu category) is UNKNOWN while pcie and mem both PASS:
	// PCIe watch must recover; Memory watch (same gpu category) must hold recovery.
	h.poll(pciePass, memPass, gpuDriverErr)
	require.Len(t, h.batches, 2)
	require.Len(t, h.batches[1], 1)
	assert.Equal(t, DCGMWatchPcie, h.batches[1][0].CheckName)
	assert.True(t, h.batches[1][0].IsHealthy)

	// Once gpu-category error clears, Memory watch recovers too.
	h.poll(pciePass, memPass)
	require.Len(t, h.batches, 3)
	require.Len(t, h.batches[2], 1)
	assert.Equal(t, DCGMWatchMem, h.batches[2][0].CheckName)
	assert.True(t, h.batches[2][0].IsHealthy)
}

func TestDCGMGPUCollection_SamePCIReplacementClearsStaleUUIDWhileMissingStaysFaulted(t *testing.T) {
	// Start from persisted state simulating a bare-metal reboot with three raised GPU outages
	// plus a node-level outage: GPU-OLD at 0000:1a:00.0, GPU-GONE at 0000:1b:00.0, and UUID-only GPU-NOPCI.
	h := newDCGMHarness(t, func(c *Config) {
		c.SavedState = statefile.State{
			DCGMGPUCollection: map[string]statefile.GPUOutageState{
				"GPU-OLD":   {PCI: "0000:1a:00.0"},
				"GPU-GONE":  {PCI: "0000:1b:00.0"},
				"GPU-NOPCI": {PCI: ""},
				"":          {},
			},
		}
	})

	// Unhealthy replacement at 0000:1a:00.0 (PASS + UNKNOWN) and another empty-PCI GPU must NOT clear
	// GPU-OLD or GPU-NOPCI.
	gpuNewPass := dcgmResult("dcgm_health_row_remap_failure", "gpu", verdict.Pass, "GPU-NEW", "00000000:1A:00.0")
	gpuNewErr := dcgmUnknownResult("dcgm_health_pci_replay_rate", "pcie", []string{"GPU-NEW"}, "DCGM_ST_NVML_ERROR")
	otherNoPCI := dcgmResult("dcgm_health_row_remap_failure", "gpu", verdict.Pass, "GPU-OTHER", "")
	h.poll(gpuNewPass, gpuNewErr, otherNoPCI)
	require.Len(t, h.batches, 1) // only connectivity + watch baselines

	for _, e := range h.batches[0] {
		assert.NotEqual(t, DCGMGPUCollectionCheckName, e.CheckName)
	}

	// GPU-NEW is now clean in GPU-OLD's PCI slot; GPU-GONE is absent and GPU-NOPCI has empty PCI.
	// Only GPU-OLD recovers; GPU-GONE, GPU-NOPCI, and node-level stay faulted.
	h.poll(gpuNewPass, otherNoPCI)
	require.Len(t, h.batches, 2)

	var recovered []string
	for _, e := range h.batches[1] {
		if e.CheckName == DCGMGPUCollectionCheckName && e.IsHealthy {
			if len(e.EntitiesImpacted) == 0 {
				recovered = append(recovered, "")
			} else {
				recovered = append(recovered, e.EntitiesImpacted[1].EntityValue)
				assert.Equal(t, "0000:1a:00.0", e.EntitiesImpacted[0].EntityValue)
			}
		}
	}

	assert.Equal(t, []string{"GPU-OLD"}, recovered, "replaced GPU recovers while missing/empty-PCI/node stay faulted")
	assert.Contains(t, h.saved.DCGMGPUCollection, "GPU-GONE")
	assert.Contains(t, h.saved.DCGMGPUCollection, "GPU-NOPCI")
	assert.Contains(t, h.saved.DCGMGPUCollection, "")
	assert.NotContains(t, h.saved.DCGMGPUCollection, "GPU-OLD")

	// Once GPU-NEW-2 takes GPU-GONE's slot and GPU-NOPCI itself reports clean, all remaining outages clear.
	gpuNew2 := dcgmResult("dcgm_health_row_remap_failure", "gpu", verdict.Pass, "GPU-NEW-2", "00000000:1B:00.0")
	gpuNoPCIPass := dcgmResult("dcgm_health_row_remap_failure", "gpu", verdict.Pass, "GPU-NOPCI", "")
	h.poll(gpuNewPass, gpuNew2, gpuNoPCIPass)
	require.Len(t, h.batches, 3)
	assert.Empty(t, h.saved.DCGMGPUCollection)
}

func TestDCGMCollectionOutage_FailClosedRegressions(t *testing.T) {
	t.Run("source-held per-GPU outage blocks entity-less node recovery", func(t *testing.T) {
		h := newDCGMHarness(t, func(c *Config) {
			c.SavedState = statefile.State{
				DCGMGPUCollection: map[string]statefile.GPUOutageState{
					"GPU-1": {PCI: "0000:1a:00.0"},
				},
			}
		})

		// Raise node-level outage in gpu category while nvlinkUnowned holds restored GPU-1,
		// then poll GPU-1 PASS + nvlinkUnowned: GPU-1 stays held, so entity-less node recovery must also hold.
		unnamedGPU := dcgmUnknownResult("dcgm_health_row_remap_failure", "gpu", nil, "GPU UUID unavailable")
		gpu1Pass := dcgmResult("dcgm_health_row_remap_failure", "gpu", verdict.Pass, "GPU-1", "0000:1a:00.0")
		nvlinkUnowned := dcgmUnknownResult("dcgm_health_nvlink_down", "nvlink", []string{dcgmSourceEntity}, "DCGM_ST_NOT_SUPPORTED")

		h.poll(gpu1Pass, unnamedGPU, nvlinkUnowned)
		h.now = h.now.Add(6 * time.Minute)
		h.poll(gpu1Pass, unnamedGPU, nvlinkUnowned)
		require.Contains(t, h.saved.DCGMGPUCollection, "GPU-1")
		require.Contains(t, h.saved.DCGMGPUCollection, "")

		// Poll 3: unnamedGPU clears, gpu1Pass baselines NVHVGpuMemWatch, but nvlinkUnowned still holds GPU-1,
		// so NO NVHVGpuDcgmCollectionFailure recovery (neither GPU-1 nor entity-less node) may be emitted.
		before := len(h.events())
		h.poll(gpu1Pass, nvlinkUnowned)

		for _, e := range h.events()[before:] {
			assert.NotEqual(t, DCGMGPUCollectionCheckName, e.CheckName, "entity-less node recovery must not fire while GPU-1 is held")
		}

		assert.Contains(t, h.saved.DCGMGPUCollection, "GPU-1")
		assert.Contains(t, h.saved.DCGMGPUCollection, "")
	})

	t.Run("unraised timers hold during INFO warmup and same-category source failures", func(t *testing.T) {
		h := newDCGMHarness(t, nil)

		gpu1Err := dcgmUnknownResult("dcgm_health_row_remap_failure", "gpu", []string{"GPU-1"}, "DCGM_ST_NVML_ERROR")
		gpu1Info := dcgmResult("dcgm_health_clocks_event_power", "gpu", verdict.Info, "GPU-1", "0000:1a:00.0")
		gpu2Pass := dcgmResult("dcgm_health_row_remap_failure", "gpu", verdict.Pass, "GPU-2", "0000:1b:00.0")
		gpuUnowned := dcgmUnknownResult("dcgm_health_power_unreadable", "gpu", []string{dcgmSourceEntity}, "DCGM_ST_GENERIC_ERROR")

		h.poll(gpu1Err, gpu2Pass)
		h.now = h.now.Add(2 * time.Minute)
		h.poll(gpu1Info, gpu2Pass) // INFO does not evaluate GPU-1 -> must NOT reset timer
		h.now = h.now.Add(2 * time.Minute)
		h.poll(gpuUnowned, gpu2Pass) // same-category source error -> must NOT reset timer
		h.now = h.now.Add(2 * time.Minute)
		h.poll(gpu1Err, gpu2Pass) // t=6m total -> raises

		var raised bool
		for _, e := range h.events() {
			if e.CheckName == DCGMGPUCollectionCheckName && !e.IsHealthy {
				raised = true
			}
		}

		assert.True(t, raised, "INFO warmup and same-category source failures must not reset unraised GPU timer")
	})

	t.Run("restored outage stays fail-closed after post-restart failure in another category", func(t *testing.T) {
		h := newDCGMHarness(t, func(c *Config) {
			c.SavedState = statefile.State{
				DCGMGPUCollection: map[string]statefile.GPUOutageState{
					"GPU-1": {PCI: "0000:1a:00.0"},
				},
			}
		})

		pcieErr := dcgmUnknownResult("dcgm_health_pci_replay_rate", "pcie", []string{"GPU-1"}, "DCGM_ST_NVML_ERROR")
		pciePass := dcgmResult("dcgm_health_pci_replay_rate", "pcie", verdict.Pass, "GPU-1", "0000:1a:00.0")
		gpuUnowned := dcgmUnknownResult("dcgm_health_power_unreadable", "gpu", []string{dcgmSourceEntity}, "DCGM_ST_GENERIC_ERROR")

		h.poll(pcieErr, gpuUnowned)
		h.poll(pciePass, gpuUnowned)

		for _, e := range h.events() {
			assert.NotEqual(t, DCGMGPUCollectionCheckName, e.CheckName, "restored wildcard must survive post-restart pcie error")
		}

		// Once gpu source failure clears, GPU-1 finally recovers.
		h.poll(pciePass)
		assert.Empty(t, h.saved.DCGMGPUCollection)

		var recovered bool
		for _, e := range h.events() {
			if e.CheckName == DCGMGPUCollectionCheckName && e.IsHealthy {
				recovered = true
			}
		}

		assert.True(t, recovered)
	})

	t.Run("empty-message source failure still blocks same-category recovery", func(t *testing.T) {
		h := newDCGMHarness(t, nil)

		gpu1Err := dcgmUnknownResult("dcgm_health_row_remap_failure", "gpu", []string{"GPU-1"}, "DCGM_ST_NVML_ERROR")
		pciePass := dcgmResult("dcgm_health_pci_replay_rate", "pcie", verdict.Pass, "GPU-1", "0000:1a:00.0")
		emptyMsgSource := verdict.Result{
			CheckID:          "dcgm_health_power_unreadable",
			Category:         "gpu",
			Severity:         verdict.Unknown,
			AffectedEntities: []string{dcgmSourceEntity},
		}

		h.poll(gpu1Err, pciePass)
		h.now = h.now.Add(6 * time.Minute)
		h.poll(gpu1Err, pciePass)
		require.Contains(t, h.saved.DCGMGPUCollection, "GPU-1")

		before := len(h.batches)
		h.poll(pciePass, emptyMsgSource)
		assert.Len(t, h.batches, before, "empty-message source failure in gpu must still hold recovery")
		assert.Contains(t, h.saved.DCGMGPUCollection, "GPU-1")
	})
}

func TestDCGMFirstPollWatchSync_AfterRestartOrReboot(t *testing.T) {
	t.Run("active fatal faults emit per-code healthy events for passing and suppressed checks once", func(t *testing.T) {
		h := newDCGMHarness(t, func(cfg *Config) {
			cfg.DCGM.Policy = mustDCGMPolicy(t, []string{"DCGM_FR_VOLATILE_SBE_DETECTED:WARN"}, nil)
		})

		// First complete poll after restart: 2 active faults (B stayed, D new), 2 passed (A, C cleared),
		// 1 suppressed WARN (counts as passed).
		rowPass := dcgmResult("dcgm_health_row_remap_failure", "gpu", verdict.Pass, "GPU-1", "0000:1a:00.0")
		pendFail := dcgmResult("dcgm_health_pending_page_retirements", "gpu", verdict.Critical, "GPU-1", "0000:1a:00.0")
		sramFail := dcgmResult("dcgm_health_sram_threshold", "gpu", verdict.Critical, "GPU-1", "0000:1a:00.0")
		dbePass := dcgmResult("dcgm_health_volatile_dbe_detected", "gpu", verdict.Pass, "GPU-1", "0000:1a:00.0")
		sbeSuppressed := dcgmResult("dcgm_health_volatile_sbe_detected", "gpu", verdict.Warning, "GPU-1", "0000:1a:00.0")

		h.poll(rowPass, pendFail, sramFail, dbePass, sbeSuppressed)
		require.Len(t, h.batches, 1)

		var unhealthy, healthyCodes []string
		seenHealthy := false

		for _, e := range h.batches[0] {
			if e.CheckName != DCGMWatchMem {
				continue
			}

			if !e.IsHealthy {
				assert.False(t, seenHealthy, "unhealthy events must precede healthy per-code clears")
				unhealthy = append(unhealthy, e.ErrorCode...)
			} else {
				seenHealthy = true
				require.Len(t, e.ErrorCode, 1)
				healthyCodes = append(healthyCodes, e.ErrorCode[0])
			}
		}

		assert.ElementsMatch(t, []string{"DCGM_FR_PENDING_PAGE_RETIREMENTS", "DCGM_FR_SRAM_THRESHOLD"}, unhealthy)
		assert.Equal(t, []string{
			"DCGM_FR_ROW_REMAP_FAILURE",
			"DCGM_FR_VOLATILE_DBE_DETECTED",
			"DCGM_FR_VOLATILE_SBE_DETECTED",
		}, healthyCodes)

		// Poll 2 with identical state emits nothing (no repeated per-code healthy events).
		h.poll(rowPass, pendFail, sramFail, dbePass, sbeSuppressed)
		assert.Len(t, h.batches, 1)
	})

	t.Run("only non-fatal WARN active emits watch-wide healthy baseline to clear stale fatal fault", func(t *testing.T) {
		h := newDCGMHarness(t, nil)

		rowPass := dcgmResult("dcgm_health_row_remap_failure", "gpu", verdict.Pass, "GPU-1", "0000:1a:00.0")
		pendWarn := dcgmResult("dcgm_health_pending_page_retirements", "gpu", verdict.Warning, "GPU-1", "0000:1a:00.0")
		h.poll(rowPass, pendWarn)
		require.Len(t, h.batches, 1)

		var gotWarn, gotWatchWideHealthy bool
		for _, e := range h.batches[0] {
			if e.CheckName != DCGMWatchMem {
				continue
			}

			if !e.IsHealthy && !e.IsFatal {
				gotWarn = true
			}

			if e.IsHealthy {
				assert.Empty(t, e.ErrorCode, "watch with zero fatal faults emits watch-wide baseline")
				gotWatchWideHealthy = true
			}
		}

		assert.True(t, gotWarn)
		assert.True(t, gotWatchWideHealthy)
	})

	t.Run("fault cleared after warmup INFO emits single per-code recovery without duplicate", func(t *testing.T) {
		h := newDCGMHarness(t, nil)

		downFail := dcgmResult("dcgm_health_nvlink_down", "nvlink", verdict.Critical, "GPU-1", "0000:1a:00.0")
		critFail := dcgmResult("dcgm_health_nvlink_error_critical", "nvlink", verdict.Critical, "GPU-1", "0000:1a:00.0")
		crcInfo := dcgmResult("dcgm_health_nvlink_crc_error_threshold", "nvlink", verdict.Info, "GPU-1", "0000:1a:00.0")

		// Poll 1: warm-up INFO -> baselined stays false, both faults recorded in memory.
		h.poll(downFail, critFail, crcInfo)
		require.Len(t, h.batches, 1)

		// Poll 2: warm-up finishes; critFail cleared to PASS while downFail remains active.
		critPass := dcgmResult("dcgm_health_nvlink_error_critical", "nvlink", verdict.Pass, "GPU-1", "0000:1a:00.0")
		crcPass := dcgmResult("dcgm_health_nvlink_crc_error_threshold", "nvlink", verdict.Pass, "GPU-1", "0000:1a:00.0")
		h.poll(downFail, critPass, crcPass)
		require.Len(t, h.batches, 2)

		var cleared []string
		for _, e := range h.batches[1] {
			if e.CheckName == DCGMWatchNvlink && e.IsHealthy {
				require.Len(t, e.ErrorCode, 1)
				cleared = append(cleared, e.ErrorCode[0])
			}
		}

		assert.ElementsMatch(t, []string{"DCGM_FR_NVLINK_ERROR_CRITICAL", "DCGM_FR_NVLINK_CRC_ERROR_THRESHOLD"}, cleared)
		critGauge := metrics.DCGMActiveFaults.WithLabelValues(
			h.m.cfg.NodeName, DCGMWatchNvlink, "GPU-1", "DCGM_FR_NVLINK_ERROR_CRITICAL", "true", "EXECUTE_REMEDIATION",
		)
		assert.InDelta(t, 0, testutil.ToFloat64(critGauge), 0)
	})
}
