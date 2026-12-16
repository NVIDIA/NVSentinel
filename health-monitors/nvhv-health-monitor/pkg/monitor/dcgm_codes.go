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
	"strings"

	"github.com/nvidia/nvsentinel/health-monitors/nvhv-health-monitor/pkg/verdict"
)

const (
	// DCGMComponentClass is used on every DCGM health event (watches and
	// outages), matching gpu-health-monitor and post-reboot rules.
	DCGMComponentClass = "GPU"

	// DCGM watch check names published by nvhv-health-monitor.
	DCGMWatchPcie    = "NVHVGpuPcieWatch"
	DCGMWatchNvlink  = "NVHVGpuNvlinkWatch"
	DCGMWatchMem     = "NVHVGpuMemWatch"
	DCGMWatchInforom = "NVHVGpuInforomWatch"
	DCGMWatchThermal = "NVHVGpuThermalWatch"
	DCGMWatchPower   = "NVHVGpuPowerWatch"
	DCGMWatchDriver  = "NVHVGpuDriverWatch"
	DCGMWatchAll     = "NVHVGpuAllWatch"

	// DCGM outage check names and error codes.
	DCGMConnectivityCheckName  = "NVHVDcgmConnectivityFailure"
	DCGMGPUCollectionCheckName = "NVHVGpuDcgmCollectionFailure"
	DCGMConnectivityErrorCode  = "DCGM_CONNECTIVITY_ERROR"
	DCGMGPUCollectionErrorCode = "DCGM_GPU_COLLECTION_ERROR"

	dcgmCheckPrefix            = "dcgm_health_"
	dcgmSharedFabricSuffix     = "_shared_fabric"
	dcgmObservedGPUID          = "dcgm_gpu_id"
	dcgmObservedPCIAddress     = "dcgm_pci_address"
	dcgmObservedUnknownCode    = "dcgm_unknown_codes"
	dcgmSourceEntity           = "dcgm_health"
	dcgmBusyObservedSource     = "source"
	dcgmCategoryGPU            = "gpu"
	dcgmCategoryNVLink         = "nvlink"
	dcgmCategoryPCIe           = "pcie"
	dcgmIMEXUnhealthyCode      = "DCGM_FR_IMEX_UNHEALTHY"
	dcgmIncompletePrefix       = "DCGM health incomplete for "
	dcgmNVLinkNonGPUIMEXPrefix = "nvlink: DCGM reported a fault on a non-GPU entity: IMEX "
)

// dcgmCodeAliases maps deprecated DCGM_FR_* alias names to their canonical
// DCGM_FR_* name so aliases match across configuration and NVHV checks.
var dcgmCodeAliases = map[string]string{
	"DCGM_FR_CLOCK_THROTTLE_THERMAL": "DCGM_FR_CLOCKS_EVENT_THERMAL",
	"DCGM_FR_CLOCK_THROTTLE_POWER":   "DCGM_FR_CLOCKS_EVENT_POWER",
	"DCGM_FR_THROTTLING_VIOLATION":   "DCGM_FR_CLOCKS_EVENT_VIOLATION",
}

// isDCGMHealthCheck reports whether checkID belongs to NVHV's dcgm_health_*
// passive health checks.
func isDCGMHealthCheck(checkID string) bool {
	return strings.HasPrefix(checkID, dcgmCheckPrefix)
}

// isDCGMBusyResult reports whether r is a collection_source_busy verdict for a
// stuck DCGM call. NVHV tracks the sensor as "gpu.dcgm" and native DCGM calls
// as "dcgm", so both identify a wedged DCGM source.
func isDCGMBusyResult(r verdict.Result) bool {
	if r.CheckID != collectionSourceBusy {
		return false
	}

	src := r.ObservedStrings[dcgmBusyObservedSource]

	return src == "dcgm" || src == "gpu.dcgm"
}

// canonicalDCGMCode normalizes deprecated DCGM_FR_* aliases to their canonical
// DCGM_FR_* name so suppression and overrides match.
func canonicalDCGMCode(code string) string {
	upper := strings.ToUpper(strings.TrimSpace(code))
	if canonical, ok := dcgmCodeAliases[upper]; ok {
		return canonical
	}

	return upper
}

// NVHV names dedicated checks after their DCGM codes. The GPU category spans
// several watches, so use the category alone only for unlisted checks.
func dcgmWatch(stem, category string) string {
	switch stem {
	case "pci_replay_rate", "unknown_pcie":
		return DCGMWatchPcie
	case "nvlink_error_threshold", "nvlink_down", "nvlink_crc_error_threshold", "nvlink_error_critical",
		"nvlink_effective_ber_threshold", "nvlink_symbol_ber_threshold", "unknown_nvlink":
		return DCGMWatchNvlink
	case "volatile_dbe_detected", "volatile_sbe_detected", "pending_page_retirements", "retired_pages_limit",
		"retired_pages_dbe_limit", "row_remap_failure", "dbe_pending_page_retirements", "uncorrectable_row_remap",
		"pending_row_remap", "sram_threshold", "uncorrectable_row_remap_limit":
		return DCGMWatchMem
	case "corrupt_inforom":
		return DCGMWatchInforom
	case "clocks_event_thermal", "thermal_violations", "temp_violation":
		return DCGMWatchThermal
	case "power_unreadable", "clocks_event_power":
		return DCGMWatchPower
	case "gpu_recovery_reset", "gpu_recovery_reboot", "gpu_recovery_drain_p2p", "gpu_recovery_drain_reset",
		"gpu_recovery_imex_domain":
		return DCGMWatchDriver
	case "unknown_gpu":
		return DCGMWatchAll
	}

	return dcgmCategoryWatch(category)
}

func dcgmCategoryWatch(category string) string {
	switch strings.ToLower(category) {
	case dcgmCategoryPCIe:
		return DCGMWatchPcie
	case dcgmCategoryNVLink:
		return DCGMWatchNvlink
	}

	return DCGMWatchAll
}

// dcgmWatchCategory returns the NVHV category that produces watch checkName.
func dcgmWatchCategory(checkName string) string {
	switch checkName {
	case DCGMWatchPcie:
		return dcgmCategoryPCIe
	case DCGMWatchNvlink:
		return dcgmCategoryNVLink
	default:
		return dcgmCategoryGPU
	}
}

// normalizeDCGMPCI normalizes NVHV's dcgm_pci_address (such as
// "00000000:1A:00.0") to lowercase 4-digit domain form ("0000:1a:00.0").
func normalizeDCGMPCI(raw string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	domain, rest, ok := strings.Cut(s, ":")

	if !ok || strings.Count(rest, ":") != 1 {
		return s
	}

	if len(domain) > 4 && len(strings.TrimLeft(domain, "0")) <= 4 {
		domain = domain[len(domain)-4:]
	}

	return domain + ":" + rest
}
