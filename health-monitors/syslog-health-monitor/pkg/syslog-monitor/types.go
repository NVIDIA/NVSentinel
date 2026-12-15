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
package syslogmonitor

import (
	"context"
	"time"

	"github.com/nvidia/nvsentinel/commons/pkg/healthpub"
	pb "github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/health-monitors/syslog-health-monitor/pkg/types"
)

const (
	// Version of the state file format
	stateFileVersion = 1
)

// Field constants for journal entries
const (
	// Boot ID field in journal entries (underscore-prefixed in real journal).
	FieldBootID         = "_BOOT_ID"
	FieldMessage        = "MESSAGE"
	FieldSyslogFacility = "SYSLOG_FACILITY"
	FieldSyslogID       = "SYSLOG_IDENTIFIER"
	FieldSystemdUnit    = "_SYSTEMD_UNIT"
	FieldTransport      = "_TRANSPORT"
	TransportKernel     = "kernel"

	GPUResetSyslogID    = "nvsentinel-gpu-reset"
	XIDErrorCheck       = "SysLogsXIDError"
	SXIDErrorCheck      = "SysLogsSXIDError"
	GPUFallenOffCheck   = "SysLogsGPUFallenOff"
	NICDriverErrorCheck = "SysLogsNICDriverError"
	// GPUStopChannelTimeoutCheck is opt-in: it is not in the default -checks list.
	GPUStopChannelTimeoutCheck = "SysLogsGPUStopChannelTimeout"
)

// CancellationSupportedChecks lists checks whose handler attaches a Resolver.
// Append here when wiring SetCancellationResolver into a new handler.
var CancellationSupportedChecks = []string{
	XIDErrorCheck,
}

// syslogMonitorState represents the persistent state of the syslog monitor
type syslogMonitorState struct {
	Version          int               `json:"version"`
	BootID           string            `json:"boot_id"`
	CheckLastCursors map[string]string `json:"check_last_cursors"`
	// BootStartScanDone is true once the post-reboot boot-start journal
	// scan has completed. Persisted so that a restart between the healthy
	// event flush and the scan does not silently fall back to SeekTail.
	BootStartScanDone bool `json:"boot_start_scan_done"`
}

// SyslogMonitor monitors journal logs for error patterns
type SyslogMonitor struct {
	nodeName              string
	checks                []CheckDefinition
	defaultAgentName      string
	defaultComponentClass string
	processingStrategy    pb.ProcessingStrategy
	pollingInterval       string
	// Map of check name to last processed cursor
	checkLastCursors map[string]string
	// Factory for creating Journal instances
	journalFactory JournalFactory
	// Current system boot ID
	currentBootID string
	// Path to state file for persistence
	stateFilePath string
	// Map of check name to handler
	checkToHandlerMap map[string]types.Handler
	// Endpoint to the XID analyser service
	xidAnalyserEndpoint string
	// Non-empty from the moment handleBootIDChange detects a reboot until
	// the post-reboot healthy events have been delivered. Holds
	// the new BootID to be persisted once tryFlushPostRebootBootIDClear
	// successfully delivers all events. Run() retries the flush at the
	// top of every poll cycle, bounding recovery to one polling cadence
	// after PC returns. Single-goroutine access (Run() is serialised by
	// main's ticker loop), so no mutex is required.
	pendingPostRebootBootID string
	// postRebootInit is true after handleBootIDChange clears cursors and
	// before the first successful journal scan on the new boot. While set,
	// processJournalEntries seeks to the beginning of the current boot's
	// journal instead of the tail, so entries emitted between boot and
	// monitor startup are not missed. Single-goroutine access.
	postRebootInit bool
	// bootScanSeekTarget is the time the boot-start scan seeks to. It is
	// taken once, so a scan that stops before it stores a cursor seeks to
	// the same entries on the next poll. Single-goroutine access.
	bootScanSeekTarget time.Time
	// bootLookbackWindow limits how far back the post-reboot journal scan
	// reaches. Configurable via --boot-lookback-window CLI flag.
	bootLookbackWindow time.Duration
	// pub is the long-lived publisher, in socket or direct mode.
	pub *healthpub.Publisher
	// runCtx bounds the publishes of the current run: when it ends, at
	// shutdown, a publish waiting on the deployment platform connector returns
	// with its batch withdrawn. The context of the most recent Run; nil before
	// the first, as in tests.
	runCtx context.Context
}

// CheckDefinition matches the structure of each check in the YAML config file
type CheckDefinition struct {
	Name        string   `yaml:"name"`
	Tags        []string `yaml:"tags"`
	JournalPath string   `yaml:"journalPath"`
}
