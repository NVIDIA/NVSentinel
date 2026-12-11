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
	// SkipReasonArchUnsupported is the SkipReason when a check or GPU
	// architecture is outside NVHV's catalog.
	SkipReasonArchUnsupported = "SIGNAL_UNAVAILABLE_ARCHITECTURE"
	// SkipReasonCheckDisabled is the SkipReason when a check is explicitly
	// disabled in NVHV's config.
	SkipReasonCheckDisabled = "CHECK_DISABLED"
)

// Request is what the monitor asks of NVHV for one poll.
type Request struct {
	// XidFrom and XidTo bound the Xid journal read to the interval (XidFrom,
	// XidTo], in Unix seconds. A nil bound is unbounded.
	XidFrom, XidTo *int64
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
	// ObservedIntMaps holds observed struct values whose keys and values are
	// integers (such as dcgm_unknown_codes), by name.
	ObservedIntMaps map[string]map[int64]int64
}
