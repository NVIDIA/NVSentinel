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
	"regexp"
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

	dcgmCheckPrefix         = "dcgm_health_"
	dcgmUnknownCheckPrefix  = "dcgm_health_unknown_"
	dcgmSharedFabricSuffix  = "_shared_fabric"
	dcgmObservedGPUID       = "dcgm_gpu_id"
	dcgmObservedPCIAddress  = "dcgm_pci_address"
	dcgmObservedUnknownCode = "dcgm_unknown_codes"
	dcgmSourceEntity        = "dcgm_health"
	dcgmBusyCheckID         = "collection_source_busy"
	dcgmBusyObservedSource  = "source"
	dcgmTruncationFragment  = "omitted incidents"
)

type dcgmCheckSpec struct {
	watchName string
	errorCode string
	catchAll  bool
}

type dcgmCheckEntry struct {
	watchName string
	codeNum   int64
	catchAll  bool
}

// dcgmChecks maps NVHV's built-in dcgm_health_* base check IDs (with
// "_shared_fabric" stripped before lookup) to their watch name and DCGM error
// code number (resolved via dcgmCodeNames).
var dcgmChecks = map[string]dcgmCheckEntry{
	// PCIe watch
	"dcgm_health_pci_replay_rate": {watchName: DCGMWatchPcie, codeNum: 3},
	"dcgm_health_unknown_pcie":    {watchName: DCGMWatchPcie, catchAll: true},

	// NVLink watch (covers both node-scoped and *_shared_fabric checks)
	"dcgm_health_nvlink_error_threshold":         {watchName: DCGMWatchNvlink, codeNum: 13},
	"dcgm_health_nvlink_down":                    {watchName: DCGMWatchNvlink, codeNum: 14},
	"dcgm_health_nvlink_crc_error_threshold":     {watchName: DCGMWatchNvlink, codeNum: 70},
	"dcgm_health_nvlink_error_critical":          {watchName: DCGMWatchNvlink, codeNum: 71},
	"dcgm_health_nvlink_effective_ber_threshold": {watchName: DCGMWatchNvlink, codeNum: 119},
	"dcgm_health_nvlink_symbol_ber_threshold":    {watchName: DCGMWatchNvlink, codeNum: 121},
	"dcgm_health_unknown_nvlink":                 {watchName: DCGMWatchNvlink, catchAll: true},

	// Memory watch
	"dcgm_health_volatile_dbe_detected":         {watchName: DCGMWatchMem, codeNum: 4},
	"dcgm_health_volatile_sbe_detected":         {watchName: DCGMWatchMem, codeNum: 5},
	"dcgm_health_pending_page_retirements":      {watchName: DCGMWatchMem, codeNum: 6},
	"dcgm_health_retired_pages_limit":           {watchName: DCGMWatchMem, codeNum: 7},
	"dcgm_health_retired_pages_dbe_limit":       {watchName: DCGMWatchMem, codeNum: 8},
	"dcgm_health_row_remap_failure":             {watchName: DCGMWatchMem, codeNum: 80},
	"dcgm_health_dbe_pending_page_retirements":  {watchName: DCGMWatchMem, codeNum: 83},
	"dcgm_health_uncorrectable_row_remap":       {watchName: DCGMWatchMem, codeNum: 84},
	"dcgm_health_pending_row_remap":             {watchName: DCGMWatchMem, codeNum: 85},
	"dcgm_health_sram_threshold":                {watchName: DCGMWatchMem, codeNum: 118},
	"dcgm_health_uncorrectable_row_remap_limit": {watchName: DCGMWatchMem, codeNum: 132},

	// InfoROM watch
	"dcgm_health_corrupt_inforom": {watchName: DCGMWatchInforom, codeNum: 9},

	// Thermal watch
	"dcgm_health_clocks_event_thermal": {watchName: DCGMWatchThermal, codeNum: 10},
	"dcgm_health_thermal_violations":   {watchName: DCGMWatchThermal, codeNum: 40},
	"dcgm_health_temp_violation":       {watchName: DCGMWatchThermal, codeNum: 42},

	// Power watch
	"dcgm_health_power_unreadable":   {watchName: DCGMWatchPower, codeNum: 11},
	"dcgm_health_clocks_event_power": {watchName: DCGMWatchPower, codeNum: 12},

	// Driver watch
	"dcgm_health_gpu_recovery_reset":       {watchName: DCGMWatchDriver, codeNum: 125},
	"dcgm_health_gpu_recovery_reboot":      {watchName: DCGMWatchDriver, codeNum: 126},
	"dcgm_health_gpu_recovery_drain_p2p":   {watchName: DCGMWatchDriver, codeNum: 127},
	"dcgm_health_gpu_recovery_drain_reset": {watchName: DCGMWatchDriver, codeNum: 128},
	"dcgm_health_gpu_recovery_imex_domain": {watchName: DCGMWatchDriver, codeNum: 142},

	// GPU category catch-all
	"dcgm_health_unknown_gpu": {watchName: DCGMWatchAll, catchAll: true},
}

// dcgmCodeAliases maps deprecated DCGM_FR_* alias names to their canonical
// numeric code in dcgmCodeNames so aliases match by code number.
var dcgmCodeAliases = map[string]int64{
	"DCGM_FR_CLOCK_THROTTLE_THERMAL": 10,
	"DCGM_FR_CLOCK_THROTTLE_POWER":   12,
	"DCGM_FR_THROTTLING_VIOLATION":   43,
}

// dcgmCodeNames maps DCGM numeric error codes (from DCGM 4.x dcgm_errors.h) to
// canonical DCGM_FR_<NAME> strings for resolving dcgm_health_* and catch-all codes.
var dcgmCodeNames = map[int64]string{
	0:   "DCGM_FR_OK",
	1:   "DCGM_FR_UNKNOWN",
	2:   "DCGM_FR_UNRECOGNIZED",
	3:   "DCGM_FR_PCI_REPLAY_RATE",
	4:   "DCGM_FR_VOLATILE_DBE_DETECTED",
	5:   "DCGM_FR_VOLATILE_SBE_DETECTED",
	6:   "DCGM_FR_PENDING_PAGE_RETIREMENTS",
	7:   "DCGM_FR_RETIRED_PAGES_LIMIT",
	8:   "DCGM_FR_RETIRED_PAGES_DBE_LIMIT",
	9:   "DCGM_FR_CORRUPT_INFOROM",
	10:  "DCGM_FR_CLOCKS_EVENT_THERMAL",
	11:  "DCGM_FR_POWER_UNREADABLE",
	12:  "DCGM_FR_CLOCKS_EVENT_POWER",
	13:  "DCGM_FR_NVLINK_ERROR_THRESHOLD",
	14:  "DCGM_FR_NVLINK_DOWN",
	15:  "DCGM_FR_NVSWITCH_FATAL_ERROR",
	16:  "DCGM_FR_NVSWITCH_NON_FATAL_ERROR",
	17:  "DCGM_FR_NVSWITCH_DOWN",
	18:  "DCGM_FR_NO_ACCESS_TO_FILE",
	19:  "DCGM_FR_NVML_API",
	20:  "DCGM_FR_DEVICE_COUNT_MISMATCH",
	21:  "DCGM_FR_BAD_PARAMETER",
	22:  "DCGM_FR_CANNOT_OPEN_LIB",
	23:  "DCGM_FR_DENYLISTED_DRIVER",
	24:  "DCGM_FR_NVML_LIB_BAD",
	25:  "DCGM_FR_GRAPHICS_PROCESSES",
	26:  "DCGM_FR_HOSTENGINE_CONN",
	27:  "DCGM_FR_FIELD_QUERY",
	28:  "DCGM_FR_BAD_CUDA_ENV",
	29:  "DCGM_FR_PERSISTENCE_MODE",
	30:  "DCGM_FR_LOW_BANDWIDTH",
	31:  "DCGM_FR_HIGH_LATENCY",
	32:  "DCGM_FR_CANNOT_GET_FIELD_TAG",
	33:  "DCGM_FR_FIELD_VIOLATION",
	34:  "DCGM_FR_FIELD_THRESHOLD",
	35:  "DCGM_FR_FIELD_VIOLATION_DBL",
	36:  "DCGM_FR_FIELD_THRESHOLD_DBL",
	37:  "DCGM_FR_UNSUPPORTED_FIELD_TYPE",
	38:  "DCGM_FR_FIELD_THRESHOLD_TS",
	39:  "DCGM_FR_FIELD_THRESHOLD_TS_DBL",
	40:  "DCGM_FR_THERMAL_VIOLATIONS",
	41:  "DCGM_FR_THERMAL_VIOLATIONS_TS",
	42:  "DCGM_FR_TEMP_VIOLATION",
	43:  "DCGM_FR_CLOCKS_EVENT_VIOLATION",
	44:  "DCGM_FR_INTERNAL",
	45:  "DCGM_FR_PCIE_GENERATION",
	46:  "DCGM_FR_PCIE_WIDTH",
	47:  "DCGM_FR_ABORTED",
	48:  "DCGM_FR_TEST_DISABLED",
	49:  "DCGM_FR_CANNOT_GET_STAT",
	50:  "DCGM_FR_STRESS_LEVEL",
	51:  "DCGM_FR_CUDA_API",
	52:  "DCGM_FR_FAULTY_MEMORY",
	53:  "DCGM_FR_CANNOT_SET_WATCHES",
	54:  "DCGM_FR_CUDA_UNBOUND",
	55:  "DCGM_FR_ECC_DISABLED",
	56:  "DCGM_FR_MEMORY_ALLOC",
	57:  "DCGM_FR_CUDA_DBE",
	58:  "DCGM_FR_MEMORY_MISMATCH",
	59:  "DCGM_FR_CUDA_DEVICE",
	60:  "DCGM_FR_ECC_UNSUPPORTED",
	61:  "DCGM_FR_ECC_PENDING",
	62:  "DCGM_FR_MEMORY_BANDWIDTH",
	63:  "DCGM_FR_TARGET_POWER",
	64:  "DCGM_FR_API_FAIL",
	65:  "DCGM_FR_API_FAIL_GPU",
	66:  "DCGM_FR_CUDA_CONTEXT",
	67:  "DCGM_FR_DCGM_API",
	68:  "DCGM_FR_CONCURRENT_GPUS",
	69:  "DCGM_FR_TOO_MANY_ERRORS",
	70:  "DCGM_FR_NVLINK_CRC_ERROR_THRESHOLD",
	71:  "DCGM_FR_NVLINK_ERROR_CRITICAL",
	72:  "DCGM_FR_ENFORCED_POWER_LIMIT",
	73:  "DCGM_FR_MEMORY_ALLOC_HOST",
	74:  "DCGM_FR_GPU_OP_MODE",
	75:  "DCGM_FR_NO_MEMORY_CLOCKS",
	76:  "DCGM_FR_NO_GRAPHICS_CLOCKS",
	77:  "DCGM_FR_HAD_TO_RESTORE_STATE",
	78:  "DCGM_FR_L1TAG_UNSUPPORTED",
	79:  "DCGM_FR_L1TAG_MISCOMPARE",
	80:  "DCGM_FR_ROW_REMAP_FAILURE",
	81:  "DCGM_FR_UNCONTAINED_ERROR",
	82:  "DCGM_FR_EMPTY_GPU_LIST",
	83:  "DCGM_FR_DBE_PENDING_PAGE_RETIREMENTS",
	84:  "DCGM_FR_UNCORRECTABLE_ROW_REMAP",
	85:  "DCGM_FR_PENDING_ROW_REMAP",
	86:  "DCGM_FR_BROKEN_P2P_MEMORY_DEVICE",
	87:  "DCGM_FR_BROKEN_P2P_WRITER_DEVICE",
	88:  "DCGM_FR_NVSWITCH_NVLINK_DOWN",
	89:  "DCGM_FR_EUD_BINARY_PERMISSIONS",
	90:  "DCGM_FR_EUD_NON_ROOT_USER",
	91:  "DCGM_FR_EUD_SPAWN_FAILURE",
	92:  "DCGM_FR_EUD_TIMEOUT",
	93:  "DCGM_FR_EUD_ZOMBIE",
	94:  "DCGM_FR_EUD_NON_ZERO_EXIT_CODE",
	95:  "DCGM_FR_EUD_TEST_FAILED",
	96:  "DCGM_FR_FILE_CREATE_PERMISSIONS",
	97:  "DCGM_FR_PAUSE_RESUME_FAILED",
	98:  "DCGM_FR_PCIE_H_REPLAY_VIOLATION",
	99:  "DCGM_FR_GPU_EXPECTED_NVLINKS_UP",
	100: "DCGM_FR_NVSWITCH_EXPECTED_NVLINKS_UP",
	101: "DCGM_FR_XID_ERROR",
	102: "DCGM_FR_SBE_VIOLATION",
	103: "DCGM_FR_DBE_VIOLATION",
	104: "DCGM_FR_PCIE_REPLAY_VIOLATION",
	105: "DCGM_FR_SBE_THRESHOLD_VIOLATION",
	106: "DCGM_FR_DBE_THRESHOLD_VIOLATION",
	107: "DCGM_FR_PCIE_REPLAY_THRESHOLD_VIOLATION",
	108: "DCGM_FR_CUDA_FM_NOT_INITIALIZED",
	109: "DCGM_FR_SXID_ERROR",
	110: "DCGM_FR_GFLOPS_THRESHOLD_VIOLATION",
	111: "DCGM_FR_NAN_VALUE",
	112: "DCGM_FR_FABRIC_MANAGER_TRAINING_ERROR",
	113: "DCGM_FR_BROKEN_P2P_PCIE_MEMORY_DEVICE",
	114: "DCGM_FR_BROKEN_P2P_PCIE_WRITER_DEVICE",
	115: "DCGM_FR_BROKEN_P2P_NVLINK_MEMORY_DEVICE",
	116: "DCGM_FR_BROKEN_P2P_NVLINK_WRITER_DEVICE",
	117: "DCGM_FR_TEST_SKIPPED",
	118: "DCGM_FR_SRAM_THRESHOLD",
	119: "DCGM_FR_NVLINK_EFFECTIVE_BER_THRESHOLD",
	120: "DCGM_FR_FALLEN_OFF_BUS",
	121: "DCGM_FR_NVLINK_SYMBOL_BER_THRESHOLD",
	122: "DCGM_FR_IMEX_UNHEALTHY",
	123: "DCGM_FR_FABRIC_PROBE_STATE",
	124: "DCGM_FR_BINARY_PERMISSIONS",
	125: "DCGM_FR_GPU_RECOVERY_RESET",
	126: "DCGM_FR_GPU_RECOVERY_REBOOT",
	127: "DCGM_FR_GPU_RECOVERY_DRAIN_P2P",
	128: "DCGM_FR_GPU_RECOVERY_DRAIN_RESET",
	129: "DCGM_FR_NCCL_ERROR",
	130: "DCGM_FR_RETEST_REQUESTED",
	131: "DCGM_FR_CONTAINED_ERROR",
	132: "DCGM_FR_UNCORRECTABLE_ROW_REMAP_LIMIT",
	133: "DCGM_FR_CPU_SDC_TEST_FAILED",
	134: "DCGM_FR_RIST_TEST_FAILED",
	135: "DCGM_FR_RIST_NO_RESULTS",
	136: "DCGM_FR_RIST_PROTOCOL",
	137: "DCGM_FR_RIST_NONZERO_EXIT",
	138: "DCGM_FR_CHILD_TERMINATED",
	139: "DCGM_FR_RIST_TIMEOUT",
	140: "DCGM_FR_RIST_HEARTBEAT_STALLED",
	141: "DCGM_FR_CHILD_SPAWN_FAILED",
	142: "DCGM_FR_GPU_RECOVERY_IMEX_DOMAIN",
	143: "DCGM_FR_ERROR_SENTINEL",
}

// pciFromErrorMessage matches "(PCI 0000:19:00.0)" in NVHV's per-GPU DCGM
// collection-failure messages when ErroredVerdict omits observed_values.
var pciFromErrorMessage = regexp.MustCompile(`\(PCI\s+([0-9a-fA-F:.-]+)\)`)

// isDCGMHealthCheck reports whether checkID belongs to NVHV's dcgm_health_*
// passive health checks.
func isDCGMHealthCheck(checkID string) bool {
	return strings.HasPrefix(checkID, dcgmCheckPrefix)
}

// isDCGMBusyResult reports whether r is a collection_source_busy verdict for a
// stuck DCGM call. NVHV tracks the sensor as "gpu.dcgm" and native DCGM calls
// as "dcgm", so both identify a wedged DCGM source.
func isDCGMBusyResult(r verdict.Result) bool {
	if r.CheckID != dcgmBusyCheckID {
		return false
	}

	src := r.ObservedStrings[dcgmBusyObservedSource]

	return src == "dcgm" || src == "gpu.dcgm"
}

// canonicalDCGMCode normalizes deprecated DCGM_FR_* aliases to their canonical
// DCGM_FR_* name so suppression and overrides match by code number.
func canonicalDCGMCode(code string) string {
	upper := strings.ToUpper(strings.TrimSpace(code))
	if num, ok := dcgmCodeAliases[upper]; ok {
		return dcgmCodeNames[num]
	}

	return upper
}

// lookupDCGMCheck resolves an NVHV dcgm_health_* check ID to its watch name and
// error code. Unknown future dcgm_health_* checks fall back by category.
func lookupDCGMCheck(checkID, category string) dcgmCheckSpec {
	baseID := strings.TrimSuffix(checkID, dcgmSharedFabricSuffix)
	if entry, ok := dcgmChecks[baseID]; ok {
		return dcgmCheckSpec{
			watchName: entry.watchName,
			errorCode: dcgmCodeNames[entry.codeNum],
			catchAll:  entry.catchAll,
		}
	}

	watch := DCGMWatchAll

	switch strings.ToLower(category) {
	case "pcie":
		watch = DCGMWatchPcie
	case "nvlink":
		watch = DCGMWatchNvlink
	}

	if strings.HasPrefix(baseID, dcgmUnknownCheckPrefix) {
		return dcgmCheckSpec{watchName: watch, catchAll: true}
	}

	stem := strings.TrimPrefix(baseID, dcgmCheckPrefix)

	return dcgmCheckSpec{
		watchName: watch,
		errorCode: canonicalDCGMCode("DCGM_FR_" + strings.ToUpper(stem)),
	}
}

// normalizeDCGMPCI normalizes NVHV's dcgm_pci_address (such as
// "00000000:1A:00.0") to lowercase 4-digit domain form ("0000:1a:00.0").
func normalizeDCGMPCI(raw string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	if s == "" {
		return ""
	}

	parts := strings.Split(s, ":")
	if len(parts) != 3 {
		return s
	}

	domain := parts[0]
	if len(domain) > 4 {
		trimmed := strings.TrimLeft(domain, "0")
		if len(trimmed) <= 4 {
			domain = domain[len(domain)-4:]
		}
	}

	return domain + ":" + parts[1] + ":" + parts[2]
}

// extractPCIFromMessages extracts and normalizes a PCI address from NVHV's
// per-GPU UNKNOWN error message when observed_values are omitted.
func extractPCIFromMessages(messages []string) string {
	for _, msg := range messages {
		if m := pciFromErrorMessage.FindStringSubmatch(msg); len(m) == 2 {
			if norm := normalizeDCGMPCI(m[1]); norm != "" && pciAddress.MatchString(norm) {
				return norm
			}
		}
	}

	return ""
}
