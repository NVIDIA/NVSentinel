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

// Package verdict holds the part of NVHV's node verdict the monitor reads, as
// plain Go values. The nvhvclient package fills it from NVHV's own schema, so
// the monitor carries no copy of NVHV's proto.
package verdict

import "time"

// Severity is the name of a value of NVHV's severity enum.
type Severity string

// The severities the monitor acts on.
const (
	Pass     Severity = "PASS"
	Info     Severity = "INFO"
	Warning  Severity = "WARNING"
	Unknown  Severity = "UNKNOWN"
	Critical Severity = "CRITICAL"
)

// Severities lists the severities the monitor's rules are written for. The
// client checks that NVHV's enum has exactly these, so an added or renamed value
// is reported at the first poll and does not silently drop faults.
var Severities = []Severity{Pass, Info, Warning, Unknown, Critical}

// Enum values the monitor's rules depend on; the client checks that NVHV's
// enums still have them.
const (
	// CategoryXid is the category of the Xid checks, whose failed reads hold
	// the Xid window.
	CategoryXid = "xid"
	// StateMonitor is the operational state of a result that needs no action.
	StateMonitor = "monitor"
	// SkipReasonArchUnsupported is NVHV's SkipReason enum name when a check
	// does not apply to the node's GPU architecture.
	SkipReasonArchUnsupported = "SIGNAL_UNAVAILABLE_ARCHITECTURE"
	// SkipReasonCheckDisabled is NVHV's SkipReason enum name when a check is
	// explicitly disabled in configuration or experimental and not enabled.
	SkipReasonCheckDisabled = "CHECK_DISABLED"
)

// Request is what the monitor asks of NVHV for one call.
type Request struct {
	// XidFrom and XidTo bound the Xid read to (XidFrom, XidTo], to the
	// microsecond; nil is unbounded.
	XidFrom, XidTo *time.Time
}

// Verdict is one node verdict.
type Verdict struct {
	SchemaVersion string
	Results       []Result
	Skipped       []Result
}

// Result is one check's result in a verdict.
type Result struct {
	CheckID  string
	Severity Severity
	// Category is the name of NVHV's category enum value, such as "xid" or "gpu".
	Category         string
	Skipped          bool
	SkipReason       string
	Messages         []string
	AffectedEntities []string
	// OperationalState is "ready", "monitor" or "drain".
	OperationalState   string
	RemediationActions []string
	// ObservedStrings holds the observed values that are strings, by name.
	ObservedStrings map[string]string
	// ObservedIntMaps holds observed struct values whose keys parse as int64
	// and whose values are integral numbers (such as dcgm_unknown_codes).
	ObservedIntMaps map[string]map[int64]int64
	// XidEvents is an Xid result's observed "events", one per distinct line.
	XidEvents []XidEvent
	// XidEventsErr is set when the observed "events" value could not be read.
	XidEventsErr error
}

// XidEvent is one entry of an Xid result's "events"; identical lines share one.
type XidEvent struct {
	NVLink5        *NVLink5Detail  `json:"nvlink5,omitempty"`
	RecoveryAction *RecoveryAction `json:"recovery_action,omitempty"`
	GPC            *int64          `json:"gpc,omitempty"`
	TPC            *int64          `json:"tpc,omitempty"`
	SM             *int64          `json:"sm,omitempty"`
	PCIAddress     string          `json:"pci_address"`
	Message        string          `json:"message"`
	XidCode        int64           `json:"xid_code"`
	// Sequence is the 1-based position of the first line in NVHV's journal
	// scan, comparable across one call's results; zero if unknown.
	Sequence int64 `json:"sequence,omitempty"`
	// LastSequence is the position of a grouped event's last line, if it differs.
	LastSequence int64 `json:"last_sequence,omitempty"`
}

// Position is the event's last line, so a line repeated after another event
// sorts after it.
func (e XidEvent) Position() int64 {
	return max(e.Sequence, e.LastSequence)
}

// NVLink5Detail is the decoded part of an NVLink5 line (Xid 144-150).
type NVLink5Detail struct {
	SubComponent string `json:"sub_component"`
	// Fatal is true when the driver marked the line Fatal, false for Nonfatal.
	Fatal bool `json:"fatal"`
}

// RecoveryAction is the change an Xid 154 line reports, as hex codes such as
// "0x0" (None).
type RecoveryAction struct {
	ToCode string `json:"to_code"`
}
