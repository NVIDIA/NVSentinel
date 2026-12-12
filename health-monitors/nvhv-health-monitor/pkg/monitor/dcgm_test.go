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
	"context"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	pb "github.com/nvidia/nvsentinel/data-models/pkg/protos"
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

func (h *dcgmHarness) pollVerdict(v *verdict.Verdict) {
	h.m.Handle(context.Background(), v, nil)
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

	switch sev {
	case verdict.Critical:
		r.AffectedEntities = []string{gpuUUID}
		r.OperationalState = "drain"
		r.RemediationActions = []string{"reset_gpu", "restart_os", "service_required"}
		r.Messages = []string{checkID + " failed on " + gpuUUID}
	case verdict.Warning:
		r.AffectedEntities = []string{gpuUUID}
		r.OperationalState = "monitor"
		r.Messages = []string{checkID + " warning on " + gpuUUID}
	case verdict.Info:
		r.AffectedEntities = []string{gpuUUID}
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
		CheckID:            dcgmBusyCheckID,
		Category:           "node",
		Severity:           verdict.Unknown,
		OperationalState:   "drain",
		RemediationActions: []string{"retry_collection"},
		Messages:           []string{"source " + source + " busy"},
		ObservedStrings:    map[string]string{dcgmBusyObservedSource: source},
	}
}

func TestDCGMDisabled_IgnoresDCGMChecksAndKeepsXidWorking(t *testing.T) {
	h := newDCGMHarness(t, func(cfg *Config) {
		cfg.DCGM.Enabled = false
	})

	h.m.Request()
	h.now = h.now.Add(15 * time.Second)

	// Even if NVHV emits dcgm_health_* CRITICAL or UNKNOWN results while
	// dcgm.enabled is false, they must neither raise faults nor generic
	// NVHVGPUCollectionFailure, while Xid window tracking still runs normally.
	h.poll(
		dcgmResult("dcgm_health_row_remap_failure", "gpu", verdict.Critical, "GPU-1", "00000000:1A:00.0"),
		dcgmUnknownResult("dcgm_health_pci_replay_rate", "pcie", []string{dcgmSourceEntity}, "no hostengine"),
		xidPass,
	)

	h.now = h.now.Add(6 * time.Minute)
	h.poll(
		dcgmUnknownResult("dcgm_health_pci_replay_rate", "pcie", []string{dcgmSourceEntity}, "no hostengine"),
		xidPass,
	)

	assert.Empty(t, h.batches, "dcgm.enabled=false must ignore all dcgm_health_* results and collection errors")

	from, _ := window(t, h.m.Request())
	assert.Equal(t, int64(2000), from, "Xid window advances from 1999 to 2000 independently of DCGM")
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

	gotChecks := map[string]bool{}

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

		gotChecks[e.CheckName] = true
	}

	assert.Equal(t, map[string]bool{
		DCGMConnectivityCheckName: true,
		DCGMWatchPcie:             true,
		DCGMWatchNvlink:           true,
		DCGMWatchMem:              true,
		DCGMWatchInforom:          true,
		DCGMWatchThermal:          true,
		DCGMWatchPower:            true,
		DCGMWatchDriver:           true,
		DCGMWatchAll:              true,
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

	h.poll(reboot, p2p, nvlinkShared, warn)
	require.Len(t, h.batches, 1)

	byCode := map[string]*pb.HealthEvent{}
	for _, e := range h.batches[0] {
		if !e.IsHealthy {
			require.Len(t, e.ErrorCode, 1)
			byCode[e.ErrorCode[0]] = e
		}
	}

	eReboot := byCode["DCGM_FR_GPU_RECOVERY_REBOOT"]
	require.NotNil(t, eReboot)
	assert.Equal(t, DCGMWatchDriver, eReboot.CheckName)
	assert.True(t, eReboot.IsFatal)
	assert.Equal(t, pb.RecommendedAction_RESTART_VM, eReboot.RecommendedAction)
	assert.Equal(t, []*pb.Entity{
		{EntityType: "PCI", EntityValue: "0000:1a:00.0"},
		{EntityType: "GPU_UUID", EntityValue: "GPU-1"},
	}, eReboot.EntitiesImpacted)

	eP2P := byCode["DCGM_FR_GPU_RECOVERY_DRAIN_P2P"]
	require.NotNil(t, eP2P)
	assert.Equal(t, pb.RecommendedAction_CONTACT_SUPPORT, eP2P.RecommendedAction)
	assert.True(t, eP2P.IsFatal)

	eNVLink := byCode["DCGM_FR_NVLINK_DOWN"]
	require.NotNil(t, eNVLink)
	assert.Equal(t, DCGMWatchNvlink, eNVLink.CheckName)
	assert.Equal(t, pb.RecommendedAction_COMPONENT_RESET, eNVLink.RecommendedAction)
	assert.Equal(t, []*pb.Entity{
		{EntityType: "PCI", EntityValue: "0000:1a:00.0"},
		{EntityType: "GPU_UUID", EntityValue: "GPU-1"},
	}, eNVLink.EntitiesImpacted, "PCI falls back to cached PCI from same poll when omitted on one result")

	eWarn := byCode["DCGM_FR_PCI_REPLAY_RATE"]
	require.NotNil(t, eWarn)
	assert.Equal(t, DCGMWatchPcie, eWarn.CheckName)
	assert.False(t, eWarn.IsFatal)
	assert.Equal(t, pb.RecommendedAction_NONE, eWarn.RecommendedAction)

	// Re-polling identical faults publishes nothing (reported once and held).
	h.poll(reboot, p2p, nvlinkShared, warn)
	assert.Len(t, h.batches, 1)
}

func TestDCGMFaultMapping_OmitsEmptyPCI(t *testing.T) {
	h := newDCGMHarness(t, nil)

	r := dcgmResult("dcgm_health_row_remap_failure", "gpu", verdict.Critical, "GPU-no-pci", "")
	h.poll(r)
	require.Len(t, h.batches, 1)

	var faultEv *pb.HealthEvent
	for _, e := range h.batches[0] {
		if !e.IsHealthy {
			faultEv = e
		}
	}

	require.NotNil(t, faultEv)
	assert.Equal(t, []*pb.Entity{{EntityType: "GPU_UUID", EntityValue: "GPU-no-pci"}}, faultEv.EntitiesImpacted)
	assert.Equal(t, pb.RecommendedAction_COMPONENT_RESET, faultEv.RecommendedAction)
}

func TestDCGMActionOverridesAndSuppression(t *testing.T) {
	h := newDCGMHarness(t, func(cfg *Config) {
		cfg.DCGM.SuppressedErrorCodes = []string{
			"DCGM_FR_CLOCK_THROTTLE_POWER",
			"DCGM_FR_NVLINK_ERROR_CRITICAL:WARN",
		}
		cfg.DCGM.ActionOverrides = map[string]string{
			"DCGM_FR_ROW_REMAP_FAILURE":   "NONE",
			"DCGM_FR_CORRUPT_INFOROM:WARN": "COMPONENT_RESET",
			"DCGM_FR_NVLINK_DOWN:FAIL":    "RESTART_VM",
		}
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
	assert.Equal(t, []string{"GPU-2"}, nvlinkCritGPUs)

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
}

func TestDCGMCatchAll_KnownAndUnnamedNumericCodes(t *testing.T) {
	h := newDCGMHarness(t, func(cfg *Config) {
		cfg.DCGM.SuppressedErrorCodes = []string{"DCGM_FR_IMEX_UNHEALTHY"}
		cfg.DCGM.ActionOverrides = map[string]string{
			"DCGM_FR_FABRIC_PROBE_STATE": "RESTART_VM",
		}
	})

	catchAll := dcgmResult("dcgm_health_unknown_gpu", "gpu", verdict.Warning, "GPU-1", "0000:1a:00.0")
	catchAll.ObservedIntMaps = map[string]map[int64]int64{
		dcgmObservedUnknownCode: {
			122: 20, // DCGM_FR_IMEX_UNHEALTHY -> suppressed
			123: 20, // DCGM_FR_FABRIC_PROBE_STATE -> overridden to RESTART_VM
			998: 10, // unnamed WARN -> NONE, non-fatal
			999: 20, // unnamed FAIL -> fail-closed CONTACT_SUPPORT, fatal
		},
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

	assert.NotContains(t, byCode, "DCGM_FR_IMEX_UNHEALTHY")

	require.Contains(t, byCode, "DCGM_FR_FABRIC_PROBE_STATE")
	assert.Equal(t, pb.RecommendedAction_RESTART_VM, byCode["DCGM_FR_FABRIC_PROBE_STATE"].RecommendedAction)
	assert.True(t, byCode["DCGM_FR_FABRIC_PROBE_STATE"].IsFatal)

	require.Contains(t, byCode, "998")
	assert.Equal(t, pb.RecommendedAction_NONE, byCode["998"].RecommendedAction)
	assert.False(t, byCode["998"].IsFatal)

	require.Contains(t, byCode, "999")
	assert.Equal(t, pb.RecommendedAction_CONTACT_SUPPORT, byCode["999"].RecommendedAction)
	assert.True(t, byCode["999"].IsFatal)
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
		cfg.DCGM.ActionOverrides = map[string]string{
			"DCGM_FR_CORRUPT_INFOROM:WARN": "COMPONENT_RESET",
			"DCGM_FR_CORRUPT_INFOROM:FAIL": "RESTART_VM",
		}
	})
	h2.poll(dcgmResult("dcgm_health_corrupt_inforom", "gpu", verdict.Critical, "GPU-1", "0000:1a:00.0"))
	require.Len(t, h2.batches, 1)
	h2.poll(dcgmResult("dcgm_health_corrupt_inforom", "gpu", verdict.Warning, "GPU-1", "0000:1a:00.0"))
	assert.Len(t, h2.batches, 1, "active fatal FAIL must not downgrade to weaker fatal WARN until PASS")
}

func TestDCGMPartialAndWatchWideRecoveryAndBatchOrdering(t *testing.T) {
	h := newDCGMHarness(t, nil)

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
	h := newDCGMHarness(t, nil)

	h.failing = true
	h.poll(dcgmResult("dcgm_health_row_remap_failure", "gpu", verdict.Critical, "GPU-1", "0000:1a:00.0"))
	assert.Empty(t, h.batches)

	gauge := metrics.DCGMActiveFaults.WithLabelValues(
		h.m.cfg.NodeName, DCGMWatchMem, "GPU-1", "DCGM_FR_ROW_REMAP_FAILURE", "true", "EXECUTE_REMEDIATION",
	)
	assert.InDelta(t, 0, testutil.ToFloat64(gauge), 0, "gauge must not update when publish fails")

	h.failing = false
	h.poll(dcgmResult("dcgm_health_row_remap_failure", "gpu", verdict.Critical, "GPU-1", "0000:1a:00.0"))
	require.Len(t, h.batches, 1)
	assert.InDelta(t, 1, testutil.ToFloat64(gauge), 0)
}

func TestDCGMConnectivityOutage_WholeUnknownBusyAndCutoverPromotion(t *testing.T) {
	for _, tc := range []struct {
		name   string
		result []verdict.Result
	}{
		{
			name:   "whole-DCGM UNKNOWN source failure",
			result: []verdict.Result{dcgmUnknownResult("dcgm_health_row_remap_failure", "gpu", []string{dcgmSourceEntity}, "DCGM_ST_CONNECTION_NOT_VALID")},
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
			require.NotNil(t, h.saved.DCGMConnectivity)
			assert.Equal(t, "STORE_ONLY", h.saved.DCGMConnectivity.Strategy)

			// Restart monitor with EXECUTE_REMEDIATION while outage continues -> promotes immediately!
			cfg2 := h.m.cfg
			cfg2.SavedState = h.saved
			cfg2.DCGM.ProcessingStrategy = pb.ProcessingStrategy_EXECUTE_REMEDIATION
			m2 := New(cfg2)
			m2.Handle(context.Background(), &verdict.Verdict{Results: tc.result}, nil)
			require.Len(t, h.batches, 2)
			assert.Equal(t, DCGMConnectivityCheckName, h.batches[1][0].CheckName)
			assert.False(t, h.batches[1][0].IsHealthy)
			assert.Equal(t, pb.ProcessingStrategy_EXECUTE_REMEDIATION, h.batches[1][0].ProcessingStrategy)
			assert.Equal(t, "EXECUTE_REMEDIATION", h.saved.DCGMConnectivity.Strategy)

			// Restart again with STORE_ONLY, then DCGM recovers -> recovers under raising strategy (EXECUTE_REMEDIATION)!
			cfg3 := cfg2
			cfg3.SavedState = h.saved
			cfg3.DCGM.ProcessingStrategy = pb.ProcessingStrategy_STORE_ONLY
			m3 := New(cfg3)
			m3.Handle(context.Background(), &verdict.Verdict{
				Results: []verdict.Result{
					dcgmResult("dcgm_health_row_remap_failure", "gpu", verdict.Pass, "GPU-1", "0000:1a:00.0"),
				},
			}, nil)

			require.Len(t, h.batches, 3)

			var connRecovery *pb.HealthEvent
			for _, e := range h.batches[2] {
				if e.CheckName == DCGMConnectivityCheckName {
					connRecovery = e
				}
			}

			require.NotNil(t, connRecovery)
			assert.True(t, connRecovery.IsHealthy)
			assert.False(t, connRecovery.IsFatal)
			assert.Empty(t, connRecovery.ErrorCode)
			assert.Equal(t, pb.RecommendedAction_NONE, connRecovery.RecommendedAction)
			assert.Equal(t, pb.ProcessingStrategy_EXECUTE_REMEDIATION, connRecovery.ProcessingStrategy)
			assert.Nil(t, h.saved.DCGMConnectivity)
		})
	}
}

func TestDCGMPerGPUCollectionFailure_SingleGPUAndMultiGPU(t *testing.T) {
	h := newDCGMHarness(t, nil)

	// Poll 1: GPU-1 fails with DCGM_ST_GPU_IS_LOST (even on a 1-GPU node with no other GPU!).
	lostGPU := dcgmUnknownResult(
		"dcgm_health_row_remap_failure", "gpu", []string{"GPU-1"},
		"measurement unavailable: DCGM health unavailable for GPU GPU-1 (PCI 00000000:1A:00.0): DCGM_ST_GPU_IS_LOST",
	)

	errCounter := metrics.DCGMGPUCollectionErrors.WithLabelValues(h.m.cfg.NodeName, "GPU-1")
	before := testutil.ToFloat64(errCounter)

	// Multiple checks failing for GPU-1 in one poll increment the error counter ONCE for that poll.
	lostGPU2 := dcgmUnknownResult(
		"dcgm_health_pci_replay_rate", "pcie", []string{"GPU-1"},
		"measurement unavailable: DCGM health unavailable for GPU GPU-1 (PCI 00000000:1A:00.0): DCGM_ST_GPU_IS_LOST",
	)

	h.poll(lostGPU, lostGPU2)
	assert.Empty(t, h.batches, "below 5m threshold nothing is sent and NVHVDcgmConnectivityFailure does not fire")
	assert.InDelta(t, before+1, testutil.ToFloat64(errCounter), 0)

	h.now = h.now.Add(5 * time.Minute)
	h.poll(lostGPU, lostGPU2)
	require.Len(t, h.batches, 1)
	require.Len(t, h.batches[0], 1)

	ev := h.batches[0][0]
	assert.Equal(t, DCGMGPUCollectionCheckName, ev.CheckName)
	assert.Equal(t, DCGMComponentClass, ev.ComponentClass)
	assert.False(t, ev.IsHealthy)
	assert.True(t, ev.IsFatal)
	assert.Equal(t, pb.RecommendedAction_CONTACT_SUPPORT, ev.RecommendedAction)
	assert.Equal(t, []string{DCGMGPUCollectionErrorCode}, ev.ErrorCode)
	assert.Equal(t, []*pb.Entity{
		{EntityType: "PCI", EntityValue: "0000:1a:00.0"},
		{EntityType: "GPU_UUID", EntityValue: "GPU-1"},
	}, ev.EntitiesImpacted)
	require.Contains(t, h.saved.DCGMGPUCollection, "GPU-1")

	// Recovery once GPU-1 collects cleanly again.
	h.poll(dcgmResult("dcgm_health_row_remap_failure", "gpu", verdict.Pass, "GPU-1", "00000000:1A:00.0"))
	require.Len(t, h.batches, 2)

	var gpuRecovery *pb.HealthEvent
	for _, e := range h.batches[1] {
		if e.CheckName == DCGMGPUCollectionCheckName {
			gpuRecovery = e
		}
	}

	require.NotNil(t, gpuRecovery)
	assert.True(t, gpuRecovery.IsHealthy)
	assert.Empty(t, gpuRecovery.ErrorCode)
	assert.Equal(t, []*pb.Entity{
		{EntityType: "PCI", EntityValue: "0000:1a:00.0"},
		{EntityType: "GPU_UUID", EntityValue: "GPU-1"},
	}, gpuRecovery.EntitiesImpacted)
	assert.Empty(t, h.saved.DCGMGPUCollection)
}

func TestDCGMPerGPUCollectionFailure_CutoverPromotionAndMultiGPUIsolation(t *testing.T) {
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

	// Cutover restart with EXECUTE_REMEDIATION while GPU-1 is still failing -> promotes immediately.
	cfg2 := h.m.cfg
	cfg2.SavedState = h.saved
	cfg2.DCGM.ProcessingStrategy = pb.ProcessingStrategy_EXECUTE_REMEDIATION
	m2 := New(cfg2)
	m2.Handle(context.Background(), &verdict.Verdict{Results: []verdict.Result{gpu1Lost, gpu2Pass}}, nil)
	require.Len(t, h.batches, 4)
	assert.Equal(t, DCGMGPUCollectionCheckName, h.batches[3][0].CheckName)
	assert.False(t, h.batches[3][0].IsHealthy)
	assert.Equal(t, pb.ProcessingStrategy_EXECUTE_REMEDIATION, h.batches[3][0].ProcessingStrategy)
	assert.Equal(t, "EXECUTE_REMEDIATION", h.saved.DCGMGPUCollection["GPU-1"].Strategy)

	// Restart back with STORE_ONLY and recover -> clears under raising strategy (EXECUTE_REMEDIATION).
	cfg3 := cfg2
	cfg3.SavedState = h.saved
	cfg3.DCGM.ProcessingStrategy = pb.ProcessingStrategy_STORE_ONLY
	m3 := New(cfg3)
	m3.Handle(context.Background(), &verdict.Verdict{
		Results: []verdict.Result{
			dcgmResult("dcgm_health_row_remap_failure", "gpu", verdict.Pass, "GPU-1", "0000:1a:00.0"),
			gpu2Pass,
		},
	}, nil)
	require.Len(t, h.batches, 5)

	var gpuRec *pb.HealthEvent
	for _, e := range h.batches[4] {
		if e.CheckName == DCGMGPUCollectionCheckName {
			gpuRec = e
		}
	}

	require.NotNil(t, gpuRec)
	assert.True(t, gpuRec.IsHealthy)
	assert.Equal(t, pb.ProcessingStrategy_EXECUTE_REMEDIATION, gpuRec.ProcessingStrategy)
	assert.Empty(t, h.saved.DCGMGPUCollection)
}

func TestDCGMCatchAll_NVLinkAndEmptyObservedCodesHoldsRecovery(t *testing.T) {
	h := newDCGMHarness(t, nil)

	nvUnknown := dcgmResult("dcgm_health_unknown_nvlink", "nvlink", verdict.Warning, "GPU-1", "0000:1a:00.0")
	nvUnknown.ObservedIntMaps = map[string]map[int64]int64{dcgmObservedUnknownCode: {998: 20}}
	nvPass := dcgmResult("dcgm_health_nvlink_down", "nvlink", verdict.Pass, "GPU-1", "0000:1a:00.0")

	h.poll(nvPass, nvUnknown)
	require.Len(t, h.batches, 1)

	var faultEv *pb.HealthEvent
	for _, e := range h.batches[0] {
		if !e.IsHealthy {
			faultEv = e
		}
	}

	require.NotNil(t, faultEv)
	assert.Equal(t, DCGMWatchNvlink, faultEv.CheckName)
	assert.Equal(t, []string{"998"}, faultEv.ErrorCode)
	assert.Equal(t, pb.RecommendedAction_CONTACT_SUPPORT, faultEv.RecommendedAction)

	// Malformed WARNING with empty dcgm_unknown_codes must hold recovery fail-closed.
	malformed := dcgmResult("dcgm_health_unknown_nvlink", "nvlink", verdict.Warning, "GPU-1", "0000:1a:00.0")
	h.poll(nvPass, malformed)
	assert.Len(t, h.batches, 1)

	// Clean PASS clears NVHVGpuNvlinkWatch.
	h.poll(nvPass, dcgmResult("dcgm_health_unknown_nvlink", "nvlink", verdict.Pass, "GPU-1", "0000:1a:00.0"))
	require.Len(t, h.batches, 2)
	assert.True(t, h.batches[1][0].IsHealthy)
	assert.Equal(t, DCGMWatchNvlink, h.batches[1][0].CheckName)
}

func TestDCGMIncompleteSnapshot_TruncationMissingUUIDAndUnownedErrorHoldRecoveries(t *testing.T) {
	h := newDCGMHarness(t, nil)

	// Poll 1: GPU-1 has active fault.
	h.poll(dcgmResult("dcgm_health_row_remap_failure", "gpu", verdict.Critical, "GPU-1", "0000:1a:00.0"))
	require.Len(t, h.batches, 1)

	// Poll 2: GPU-1 has 1024-incident truncation message -> holds recovery, never raises outage even after 6m.
	trunc := dcgmUnknownResult(
		"dcgm_health_row_remap_failure", "gpu", []string{"GPU-1"},
		"measurement unavailable: DCGM health unavailable for GPU GPU-1 (PCI 0000:1a:00.0): DCGM may have omitted incidents at its limit, so a system with none is not known to be healthy",
	)
	h.poll(trunc)
	h.now = h.now.Add(6 * time.Minute)
	h.poll(trunc)
	assert.Len(t, h.batches, 1, "truncation must hold recoveries and never raise an outage")

	// Poll 3: unowned source failure alongside valid GPU-1 PASS -> holds recovery, no outage.
	unowned := dcgmUnknownResult("dcgm_health_power_unreadable", "gpu", []string{dcgmSourceEntity}, "DCGM_ST_GENERIC_ERROR")
	passGPU1 := dcgmResult("dcgm_health_row_remap_failure", "gpu", verdict.Pass, "GPU-1", "0000:1a:00.0")
	h.poll(passGPU1, unowned)
	h.now = h.now.Add(6 * time.Minute)
	h.poll(passGPU1, unowned)
	assert.Len(t, h.batches, 1, "unowned error alongside valid GPU results must hold recovery without raising outage")

	// Poll 4: missing GPU UUID alongside valid GPU-1 PASS -> holds recovery, no outage.
	missingUUID := dcgmUnknownResult("dcgm_health_power_unreadable", "gpu", nil, "GPU UUID unavailable")
	h.poll(passGPU1, missingUUID)
	assert.Len(t, h.batches, 1, "missing GPU UUID must hold recovery without raising outage")

	// Poll 5: clean poll -> GPU-1 fault finally recovers.
	h.poll(passGPU1)
	require.Len(t, h.batches, 2)
	assert.True(t, h.batches[1][0].IsHealthy)
	assert.Equal(t, DCGMWatchMem, h.batches[1][0].CheckName)
}

func TestDCGMUnsupportedArchitectureSkips_NeverPassOrRaiseConnectivityOutage(t *testing.T) {
	h := newDCGMHarness(t, nil)

	v := &verdict.Verdict{
		Skipped: []verdict.Result{
			{
				CheckID:    "dcgm_health_pci_replay_rate",
				Category:   "pcie",
				Skipped:    true,
				SkipReason: verdict.SkipReasonArchUnsupported,
			},
			{
				CheckID:    "dcgm_health_row_remap_failure",
				Category:   "gpu",
				Skipped:    true,
				SkipReason: verdict.SkipReasonArchUnsupported,
			},
		},
	}

	h.pollVerdict(v)
	h.now = h.now.Add(10 * time.Minute)
	h.pollVerdict(v)

	assert.Empty(t, h.batches, "unsupported-architecture skips must neither emit PASS baselines nor raise NVHVDcgmConnectivityFailure")
}

func TestDCGMProcessingStrategy_ScopedIndependentlyFromUnreachable(t *testing.T) {
	h := newDCGMHarness(t, func(cfg *Config) {
		cfg.ProcessingStrategy = pb.ProcessingStrategy_STORE_ONLY
		cfg.DCGM.ProcessingStrategy = pb.ProcessingStrategy_EXECUTE_REMEDIATION
	})

	// DCGM fault uses dcgm.processingStrategy (EXECUTE_REMEDIATION).
	h.poll(dcgmResult("dcgm_health_row_remap_failure", "gpu", verdict.Critical, "GPU-1", "0000:1a:00.0"))
	require.Len(t, h.batches, 1)

	for _, e := range h.batches[0] {
		assert.Equal(t, pb.ProcessingStrategy_EXECUTE_REMEDIATION, e.ProcessingStrategy)
	}

	// NVHVUnreachable keeps top-level processingStrategy (STORE_ONLY).
	h.fail()
	h.now = h.now.Add(6 * time.Minute)
	h.fail()
	require.Len(t, h.batches, 2)
	assert.Equal(t, UnreachableCheckName, h.batches[1][0].CheckName)
	assert.Equal(t, pb.ProcessingStrategy_STORE_ONLY, h.batches[1][0].ProcessingStrategy)
}

func TestValidateDCGMPolicy(t *testing.T) {
	tests := []struct {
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
		{
			name:       "invalid suppression missing prefix",
			suppressed: []string{"PCI_REPLAY_RATE"},
			wantErr:    "must match DCGM_FR_<NAME>",
		},
		{
			name:       "invalid suppression numeric code",
			suppressed: []string{"999"},
			wantErr:    "must match DCGM_FR_<NAME>",
		},
		{
			name:       "invalid suppression severity",
			suppressed: []string{"DCGM_FR_NVLINK_DOWN:CRITICAL"},
			wantErr:    "must be WARN or FAIL",
		},
		{
			name:      "invalid override numeric key",
			overrides: map[string]string{"999": "NONE"},
			wantErr:   "must match DCGM_FR_<NAME>",
		},
		{
			name:      "invalid override action UNKNOWN",
			overrides: map[string]string{"DCGM_FR_NVLINK_DOWN": "UNKNOWN"},
			wantErr:   "invalid dcgm.actionOverrides action",
		},
		{
			name:      "invalid override action CUSTOM",
			overrides: map[string]string{"DCGM_FR_NVLINK_DOWN": "CUSTOM"},
			wantErr:   "invalid dcgm.actionOverrides action",
		},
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
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateDCGMPolicy(tt.suppressed, tt.overrides)
			if tt.wantErr == "" {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
				assert.ErrorContains(t, err, tt.wantErr)
			}
		})
	}
}

func TestNormalizeDCGMPCI(t *testing.T) {
	assert.Equal(t, "0000:1a:00.0", normalizeDCGMPCI("00000000:1A:00.0"))
	assert.Equal(t, "0000:1a:00.0", normalizeDCGMPCI("0000:1A:00.0"))
	assert.Equal(t, "00010000:1a:00.0", normalizeDCGMPCI("00010000:1A:00.0"))
	assert.Empty(t, normalizeDCGMPCI("  "))
}

func TestDCGMRecoveryPreservesExactPublishedEntities(t *testing.T) {
	t.Run("NVHVGpuDcgmCollectionFailure raised without PCI recovers without backfilling PCI", func(t *testing.T) {
		h := newDCGMHarness(t, nil)

		// GPU-1 fails collection for 5m with UUID only (no PCI in message or cache).
		lostNoPCI := dcgmUnknownResult("dcgm_health_row_remap_failure", "gpu", []string{"GPU-1"}, "DCGM_ST_GPU_IS_LOST")
		h.poll(lostNoPCI)
		h.now = h.now.Add(5 * time.Minute)
		h.poll(lostNoPCI)
		require.Len(t, h.batches, 1)
		assert.Equal(t, []*pb.Entity{{EntityType: "GPU_UUID", EntityValue: "GPU-1"}}, h.batches[0][0].EntitiesImpacted)

		// Recovery poll includes dcgm_pci_address -> recovery MUST still carry ONLY GPU_UUID
		// so fault-quarantine entitiesBelongToFault and k8s_connector entitiesMatchMessage clear it.
		h.poll(dcgmResult("dcgm_health_row_remap_failure", "gpu", verdict.Pass, "GPU-1", "00000000:1A:00.0"))
		require.Len(t, h.batches, 2)

		var rec *pb.HealthEvent
		for _, e := range h.batches[1] {
			if e.CheckName == DCGMGPUCollectionCheckName {
				rec = e
			}
		}

		require.NotNil(t, rec)
		assert.True(t, rec.IsHealthy)
		assert.Equal(t, []*pb.Entity{{EntityType: "GPU_UUID", EntityValue: "GPU-1"}}, rec.EntitiesImpacted)
	})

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
}

func TestDCGMConnectivityOutage_UnnamedGPUsAndEstablishedSession(t *testing.T) {
	for _, tc := range []struct {
		name    string
		results []verdict.Result
	}{
		{
			name: "source failure plus unnamed provisional GPUs (established session timeout)",
			results: []verdict.Result{
				dcgmUnknownResult("dcgm_health_row_remap_failure", "gpu", []string{dcgmSourceEntity}, "DCGM_ST_TIMEOUT"),
				dcgmUnknownResult("dcgm_health_row_remap_failure", "gpu", nil, "GPU UUID unavailable; DCGM_ST_TIMEOUT"),
			},
		},
		{
			name: "only unnamed provisional GPUs with zero evaluated GPUs",
			results: []verdict.Result{
				dcgmUnknownResult("dcgm_health_row_remap_failure", "gpu", nil, "GPU UUID unavailable; DCGM_ST_NVML_ERROR"),
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newDCGMHarness(t, nil)

			h.poll(tc.results...)
			h.now = h.now.Add(5 * time.Minute)
			h.poll(tc.results...)

			require.Len(t, h.batches, 1)
			require.Len(t, h.batches[0], 1)
			assert.Equal(t, DCGMConnectivityCheckName, h.batches[0][0].CheckName)
			assert.False(t, h.batches[0][0].IsHealthy)

			gauge := metrics.DCGMActiveFaults.WithLabelValues(
				h.m.cfg.NodeName, DCGMConnectivityCheckName, "", DCGMConnectivityErrorCode, "true", "EXECUTE_REMEDIATION",
			)
			assert.InDelta(t, 1, testutil.ToFloat64(gauge), 0)
		})
	}
}

func TestDCGMZeroResultsWithOppositeFabricArchSkipRaisesConnectivityOutage(t *testing.T) {
	h := newDCGMHarness(t, nil)

	// On supported architectures (e.g., H100), NVHV always puts the 6 opposite-fabric
	// NVLink checks in v.Skipped with SIGNAL_UNAVAILABLE_ARCHITECTURE. If all applicable
	// checks skip with CHECK_DISABLED or SENSOR_MISSING, NVHVDcgmConnectivityFailure must fire.
	v := &verdict.Verdict{
		Skipped: []verdict.Result{
			{
				CheckID:    "dcgm_health_nvlink_down_shared_fabric",
				Category:   "nvlink",
				Skipped:    true,
				SkipReason: verdict.SkipReasonArchUnsupported,
			},
			{
				CheckID:    "dcgm_health_row_remap_failure",
				Category:   "gpu",
				Skipped:    true,
				SkipReason: verdict.SkipReasonCheckDisabled,
			},
		},
	}

	h.pollVerdict(v)
	h.now = h.now.Add(5 * time.Minute)
	h.pollVerdict(v)

	require.Len(t, h.batches, 1)
	assert.Equal(t, DCGMConnectivityCheckName, h.batches[0][0].CheckName)
	assert.False(t, h.batches[0][0].IsHealthy)
}

func TestDCGMFirstPollIncompleteFaultRecoversOnNextCompletePoll(t *testing.T) {
	h := newDCGMHarness(t, nil)

	// Poll 1: GPU-1 reports CRITICAL row_remap_failure alongside an unowned error
	// (so complete == false and baselined stays false).
	h.poll(
		dcgmResult("dcgm_health_row_remap_failure", "gpu", verdict.Critical, "GPU-1", "0000:1a:00.0"),
		dcgmUnknownResult("dcgm_health_power_unreadable", "gpu", []string{dcgmSourceEntity}, "DCGM_ST_GENERIC_ERROR"),
	)
	require.Len(t, h.batches, 1)

	gauge := metrics.DCGMActiveFaults.WithLabelValues(
		h.m.cfg.NodeName, DCGMWatchMem, "GPU-1", "DCGM_FR_ROW_REMAP_FAILURE", "true", "EXECUTE_REMEDIATION",
	)
	assert.InDelta(t, 1, testutil.ToFloat64(gauge), 0)

	// Poll 2: complete PASS -> MUST immediately clear Poll 1's active fault and zero gauge.
	h.poll(dcgmResult("dcgm_health_row_remap_failure", "gpu", verdict.Pass, "GPU-1", "0000:1a:00.0"))
	require.Len(t, h.batches, 2)
	require.Len(t, h.batches[1], 1)
	assert.True(t, h.batches[1][0].IsHealthy)
	assert.Equal(t, DCGMWatchMem, h.batches[1][0].CheckName)
	assert.Empty(t, h.batches[1][0].ErrorCode)
	assert.InDelta(t, 0, testutil.ToFloat64(gauge), 0)
}

func TestUpgradeClearsDisabledGPUCollectionFailure(t *testing.T) {
	h := newDCGMHarness(t, func(cfg *Config) {
		cfg.DCGM.Enabled = false
		cfg.SavedState = statefile.State{CollectionRaised: []string{"gpu"}}
	})

	// During collection_source_busy (empty v.Skipped), NVHVGPUCollectionFailure must NOT clear.
	h.pollVerdict(&verdict.Verdict{
		Results: []verdict.Result{collectionResultIn("collection_source_busy", "node", verdict.Unknown, "retry_collection")},
	})
	assert.Empty(t, h.batches, "collection_source_busy must not clear persisted NVHVGPUCollectionFailure")

	// Normal poll where gpu_average_power_draw and gpu_performance_state are CHECK_DISABLED -> clears!
	h.pollVerdict(&verdict.Verdict{
		Results: []verdict.Result{xidPass},
		Skipped: []verdict.Result{
			{CheckID: "gpu_average_power_draw", Category: "gpu", Skipped: true, SkipReason: verdict.SkipReasonCheckDisabled},
			{CheckID: "gpu_performance_state", Category: "gpu", Skipped: true, SkipReason: verdict.SkipReasonCheckDisabled},
		},
	})
	require.Len(t, h.batches, 1)
	require.Len(t, h.batches[0], 1)
	assert.Equal(t, "NVHVGPUCollectionFailure", h.batches[0][0].CheckName)
	assert.True(t, h.batches[0][0].IsHealthy)
	assert.Empty(t, h.saved.CollectionRaised)
}

func TestDCGMMissingUUIDCriticalFallsBackComponentResetToRestartVM(t *testing.T) {
	h := newDCGMHarness(t, func(cfg *Config) {
		cfg.DCGM.ActionOverrides = map[string]string{
			"DCGM_FR_FABRIC_PROBE_STATE": "COMPONENT_RESET",
		}
	})

	perCode := verdict.Result{
		CheckID:            "dcgm_health_row_remap_failure",
		Category:           "gpu",
		Severity:           verdict.Critical,
		OperationalState:   "drain",
		RemediationActions: []string{"reset_gpu", "service_required"},
		Messages:           []string{"row remap failed without UUID"},
		ObservedStrings:    map[string]string{dcgmObservedPCIAddress: "00000000:1A:00.0"},
	}

	catchAll := verdict.Result{
		CheckID:          "dcgm_health_unknown_gpu",
		Category:         "gpu",
		Severity:         verdict.Warning,
		OperationalState: "monitor",
		Messages:         []string{"unknown code without UUID"},
		ObservedStrings:  map[string]string{dcgmObservedPCIAddress: "00000000:1A:00.0"},
		ObservedIntMaps:  map[string]map[int64]int64{dcgmObservedUnknownCode: {123: 20}},
	}

	errCounter := metrics.DCGMGPUCollectionErrors.WithLabelValues(h.m.cfg.NodeName, dcgmUnknownGPULabel)
	before := testutil.ToFloat64(errCounter)

	h.poll(perCode, catchAll)
	require.Len(t, h.batches, 1)
	assert.InDelta(t, before+1, testutil.ToFloat64(errCounter), 0)

	byCode := map[string]*pb.HealthEvent{}
	for _, e := range h.batches[0] {
		require.False(t, e.IsHealthy)
		byCode[e.ErrorCode[0]] = e
	}

	eMem := byCode["DCGM_FR_ROW_REMAP_FAILURE"]
	require.NotNil(t, eMem)
	assert.Equal(t, pb.RecommendedAction_RESTART_VM, eMem.RecommendedAction)
	assert.True(t, eMem.IsFatal)
	assert.Equal(t, []*pb.Entity{{EntityType: "PCI", EntityValue: "0000:1a:00.0"}}, eMem.EntitiesImpacted)

	eAll := byCode["DCGM_FR_FABRIC_PROBE_STATE"]
	require.NotNil(t, eAll)
	assert.Equal(t, pb.RecommendedAction_RESTART_VM, eAll.RecommendedAction)
	assert.True(t, eAll.IsFatal)
	assert.Equal(t, []*pb.Entity{{EntityType: "PCI", EntityValue: "0000:1a:00.0"}}, eAll.EntitiesImpacted)

	// Re-polling the same missing-UUID faults does not duplicate events.
	h.poll(perCode, catchAll)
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
		for _, b := range h.batches {
			for _, e := range b {
				checks[e.CheckName] = true
			}
		}

		assert.True(t, checks["NVHVNODECollectionFailure"], "non-DCGM busy source must reach generic collection tracker")
		assert.True(t, checks[DCGMConnectivityCheckName], "zero dcgm_health results also advances connectivity outage")
	})

	t.Run("truncated GPU holds sibling watch recovery and active GPU outage recovery", func(t *testing.T) {
		h := newDCGMHarness(t, nil)

		// Poll 1: GPU-1 has active Mem fault and loses PCIe collection for 5m.
		memFault := dcgmResult("dcgm_health_row_remap_failure", "gpu", verdict.Critical, "GPU-1", "0000:1a:00.0")
		pcieLost := dcgmUnknownResult("dcgm_health_pci_replay_rate", "pcie", []string{"GPU-1"}, "DCGM_ST_TIMEOUT")
		h.poll(memFault, pcieLost)
		h.now = h.now.Add(5 * time.Minute)
		h.poll(memFault, pcieLost)
		require.Len(t, h.batches, 2)

		// Poll 3: Mem returns PASS while PCIe reports 1024-incident truncation -> BOTH recoveries held!
		memPass := dcgmResult("dcgm_health_row_remap_failure", "gpu", verdict.Pass, "GPU-1", "0000:1a:00.0")
		pcieTrunc := dcgmUnknownResult(
			"dcgm_health_pci_replay_rate", "pcie", []string{"GPU-1"},
			"DCGM may have omitted incidents at its limit",
		)
		h.poll(memPass, pcieTrunc)
		assert.Len(t, h.batches, 2, "truncation on GPU-1 must hold sibling watch recovery and GPU outage recovery")
	})

	t.Run("transient sub-threshold outages reset timers cleanly", func(t *testing.T) {
		h := newDCGMHarness(t, nil)

		// Establish baseline first.
		clean := dcgmResult("dcgm_health_row_remap_failure", "gpu", verdict.Pass, "GPU-1", "0000:1a:00.0")
		h.poll(clean)
		require.Len(t, h.batches, 1)

		// 3m outage -> 1 clean poll -> 3m outage: must NOT fire because timer reset.
		connErr := dcgmUnknownResult("dcgm_health_row_remap_failure", "gpu", []string{dcgmSourceEntity}, "DCGM_ST_TIMEOUT")
		h.poll(connErr)
		h.now = h.now.Add(3 * time.Minute)
		h.poll(clean)
		h.now = h.now.Add(15 * time.Second)
		h.poll(connErr)
		h.now = h.now.Add(3 * time.Minute)
		h.poll(connErr)
		assert.Len(t, h.batches, 1, "connectivity timer must reset after transient recovery")

		// Same for per-GPU outage timer.
		gpuErr := dcgmUnknownResult("dcgm_health_row_remap_failure", "gpu", []string{"GPU-1"}, "DCGM_ST_GPU_IS_LOST")
		h.poll(gpuErr)
		h.now = h.now.Add(3 * time.Minute)
		h.poll(clean)
		h.now = h.now.Add(15 * time.Second)
		h.poll(gpuErr)
		h.now = h.now.Add(3 * time.Minute)
		h.poll(gpuErr)
		assert.Len(t, h.batches, 1, "per-GPU outage timer must reset after transient recovery")
	})

	t.Run("disabled DCGM mode preserves saved DCGM outages when saving Xid window", func(t *testing.T) {
		savedIn := statefile.State{
			DCGMConnectivity: &statefile.OutageState{Strategy: "EXECUTE_REMEDIATION"},
			DCGMGPUCollection: map[string]statefile.GPUOutageState{
				"GPU-1": {PCI: "0000:1a:00.0", Strategy: "EXECUTE_REMEDIATION"},
			},
		}
		h := newDCGMHarness(t, func(cfg *Config) {
			cfg.DCGM.Enabled = false
			cfg.SavedState = savedIn
		})

		h.m.Request()
		h.now = h.now.Add(15 * time.Second)
		h.poll(xidPass)

		require.NotNil(t, h.saved.DCGMConnectivity)
		assert.Equal(t, "EXECUTE_REMEDIATION", h.saved.DCGMConnectivity.Strategy)
		assert.Equal(t, savedIn.DCGMGPUCollection, h.saved.DCGMGPUCollection)
	})
}

func TestDCGM_SuppressedWarnDoesNotClearActiveFatalFail(t *testing.T) {
	h := newDCGMHarness(t, func(cfg *Config) {
		cfg.DCGM.SuppressedErrorCodes = []string{"DCGM_FR_PCI_REPLAY_RATE:WARN"}
	})

	// Poll 1: fatal FAIL publishes and latches active fault.
	h.poll(dcgmResult("dcgm_health_pci_replay_rate", "pcie", verdict.Critical, "GPU-1", "0000:1a:00.0"))
	require.Len(t, h.batches, 1)
	assert.Equal(t, float64(1), testutil.ToFloat64(metrics.DCGMActiveFaults.WithLabelValues(
		h.m.cfg.NodeName, DCGMWatchPcie, "GPU-1", "DCGM_FR_PCI_REPLAY_RATE", "true", "EXECUTE_REMEDIATION",
	)))

	// Poll 2: drops to suppressed WARN -> must NOT recover/clear the active fatal FAIL.
	suppressedBefore := testutil.ToFloat64(metrics.DCGMSuppressedIncidents.WithLabelValues(
		h.m.cfg.NodeName, "DCGM_FR_PCI_REPLAY_RATE",
	))
	h.poll(dcgmResult("dcgm_health_pci_replay_rate", "pcie", verdict.Warning, "GPU-1", "0000:1a:00.0"))
	assert.Len(t, h.batches, 1, "suppressed WARN must not publish recovery or downgrade active fatal FAIL")
	assert.InDelta(t, suppressedBefore+1, testutil.ToFloat64(metrics.DCGMSuppressedIncidents.WithLabelValues(
		h.m.cfg.NodeName, "DCGM_FR_PCI_REPLAY_RATE",
	)), 0)
	assert.Equal(t, float64(1), testutil.ToFloat64(metrics.DCGMActiveFaults.WithLabelValues(
		h.m.cfg.NodeName, DCGMWatchPcie, "GPU-1", "DCGM_FR_PCI_REPLAY_RATE", "true", "EXECUTE_REMEDIATION",
	)))

	// Poll 3: true PASS clears the active fatal FAIL and zeroes gauge.
	h.poll(dcgmResult("dcgm_health_pci_replay_rate", "pcie", verdict.Pass, "GPU-1", "0000:1a:00.0"))
	require.Len(t, h.batches, 2)

	var recovered bool
	for _, e := range h.batches[1] {
		if e.CheckName == DCGMWatchPcie && e.IsHealthy {
			recovered = true
		}
	}

	assert.True(t, recovered)
	assert.Equal(t, float64(0), testutil.ToFloat64(metrics.DCGMActiveFaults.WithLabelValues(
		h.m.cfg.NodeName, DCGMWatchPcie, "GPU-1", "DCGM_FR_PCI_REPLAY_RATE", "true", "EXECUTE_REMEDIATION",
	)))
}

func TestDCGM_EscalationRetainsBothPublishedEntityIdentities(t *testing.T) {
	h := newDCGMHarness(t, func(cfg *Config) {
		cfg.DCGM.ActionOverrides = map[string]string{
			"DCGM_FR_CORRUPT_INFOROM:WARN": "CONTACT_SUPPORT",
		}
	})

	// Poll 1: fatal WARN published without PCI -> entities = [GPU_UUID].
	h.poll(dcgmResult("dcgm_health_corrupt_inforom", "gpu", verdict.Warning, "GPU-1", ""))
	require.Len(t, h.batches, 1)

	var poll1Fault *pb.HealthEvent
	for _, e := range h.batches[0] {
		if e.CheckName == DCGMWatchInforom && !e.IsHealthy {
			poll1Fault = e
		}
	}

	require.NotNil(t, poll1Fault)
	require.Len(t, poll1Fault.EntitiesImpacted, 1)
	assert.Equal(t, "GPU_UUID", poll1Fault.EntitiesImpacted[0].EntityType)

	// Poll 2: escalates to FAIL with PCI now present -> entities = [PCI, GPU_UUID].
	h.poll(dcgmResult("dcgm_health_corrupt_inforom", "gpu", verdict.Critical, "GPU-1", "0000:1a:00.0"))
	require.Len(t, h.batches, 2)
	require.Len(t, h.batches[1], 1)
	assert.Len(t, h.batches[1][0].EntitiesImpacted, 2)

	// Poll 3: PASS must emit watch-wide recovery for BOTH published entity identities.
	h.poll(dcgmResult("dcgm_health_corrupt_inforom", "gpu", verdict.Pass, "GPU-1", "0000:1a:00.0"))
	require.Len(t, h.batches, 3)

	var recoveryEntityCounts []int
	for _, e := range h.batches[2] {
		if e.CheckName == DCGMWatchInforom && e.IsHealthy {
			recoveryEntityCounts = append(recoveryEntityCounts, len(e.EntitiesImpacted))
		}
	}

	assert.Equal(t, []int{1, 2}, recoveryEntityCounts)
}

func TestDCGM_CollectionErrorMetricCountsOncePerGPUPerPoll(t *testing.T) {
	h := newDCGMHarness(t, nil)
	beforeGPU1 := testutil.ToFloat64(metrics.DCGMGPUCollectionErrors.WithLabelValues(h.m.cfg.NodeName, "GPU-1"))
	beforeGPU3 := testutil.ToFloat64(metrics.DCGMGPUCollectionErrors.WithLabelValues(h.m.cfg.NodeName, "GPU-3"))

	// GPU-1 has both per-GPU UNKNOWN and 1024-incident truncation; GPU-3 has truncation only.
	perGPU := dcgmUnknownResult("dcgm_health_row_remap_failure", "gpu", []string{"GPU-1"}, "DCGM_ST_GPU_IS_LOST")
	truncatedGPU1 := dcgmUnknownResult(
		"dcgm_health_pci_replay_rate", "pcie", []string{"GPU-1"},
		"DCGM may have omitted incidents at its limit",
	)
	truncatedGPU3 := dcgmUnknownResult(
		"dcgm_health_pci_replay_rate", "pcie", []string{"GPU-3"},
		"DCGM may have omitted incidents at its limit",
	)
	otherOK := dcgmResult("dcgm_health_row_remap_failure", "gpu", verdict.Pass, "GPU-2", "0000:2b:00.0")

	h.poll(perGPU, truncatedGPU1, truncatedGPU3, otherOK)

	afterGPU1 := testutil.ToFloat64(metrics.DCGMGPUCollectionErrors.WithLabelValues(h.m.cfg.NodeName, "GPU-1"))
	afterGPU3 := testutil.ToFloat64(metrics.DCGMGPUCollectionErrors.WithLabelValues(h.m.cfg.NodeName, "GPU-3"))
	assert.InDelta(t, beforeGPU1+1, afterGPU1, 0, "metric must increment once per GPU per poll")
	assert.InDelta(t, beforeGPU3+1, afterGPU3, 0, "truncation-only GPU must increment metric by 1")
}

func TestDCGMConnectivityRecoveryAfterStoreOnlyToExecuteCutoverEmitsBaseline(t *testing.T) {
	h := newDCGMHarness(t, func(cfg *Config) {
		cfg.DCGM.ProcessingStrategy = pb.ProcessingStrategy_EXECUTE_REMEDIATION
		cfg.SavedState = statefile.State{
			DCGMConnectivity: &statefile.OutageState{Strategy: "STORE_ONLY"},
		}
	})

	h.poll(dcgmResult("dcgm_health_row_remap_failure", "gpu", verdict.Pass, "GPU-1", "0000:1a:00.0"))
	require.Len(t, h.batches, 1)

	var strategies []pb.ProcessingStrategy
	for _, e := range h.batches[0] {
		if e.CheckName == DCGMConnectivityCheckName && e.IsHealthy {
			strategies = append(strategies, e.ProcessingStrategy)
		}
	}

	assert.Equal(t, []pb.ProcessingStrategy{
		pb.ProcessingStrategy_STORE_ONLY,
		pb.ProcessingStrategy_EXECUTE_REMEDIATION,
	}, strategies)
}

func TestUpgradePublishesReplacementFaultsBeforeDisabledCategoryRecovery(t *testing.T) {
	h := newDCGMHarness(t, func(cfg *Config) {
		cfg.SavedState = statefile.State{CollectionRaised: []string{"gpu"}}
	})

	disabledGPU := verdict.Result{
		CheckID:    "gpu_average_power_draw",
		Category:   "gpu",
		Skipped:    true,
		SkipReason: verdict.SkipReasonCheckDisabled,
	}
	dcgmFault := dcgmResult("dcgm_health_nvlink_down", "nvlink", verdict.Critical, "GPU-1", "0000:1a:00.0")

	// When publishing the replacement fault batch fails, NVHVGPUCollectionFailure recovery must NOT be sent.
	h.failing = true
	h.pollVerdict(&verdict.Verdict{
		SchemaVersion: "0.7",
		Results:       []verdict.Result{dcgmFault},
		Skipped:       []verdict.Result{disabledGPU},
	})
	assert.Empty(t, h.batches, "disabled-category recovery must not publish before replacement faults succeed")

	// On retry when Publish succeeds, replacement faults publish in batch 0 and collection recovery in batch 1.
	h.failing = false
	h.pollVerdict(&verdict.Verdict{
		SchemaVersion: "0.7",
		Results:       []verdict.Result{dcgmFault},
		Skipped:       []verdict.Result{disabledGPU},
	})
	require.Len(t, h.batches, 2)
	assert.Equal(t, DCGMWatchNvlink, h.batches[0][0].CheckName)
	assert.False(t, h.batches[0][0].IsHealthy)
	require.Len(t, h.batches[1], 1)
	assert.Equal(t, "NVHVGPUCollectionFailure", h.batches[1][0].CheckName)
	assert.True(t, h.batches[1][0].IsHealthy)
}
