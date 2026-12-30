// Copyright (c) 2026, NVIDIA CORPORATION.  All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package datastore

import (
	"errors"
	"fmt"
	"time"

	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/store-client/pkg/query"
)

// HealthEventsAnalyzerAgent is the agent of the events that health-events-analyzer publishes. A history query
// never counts them, so a rule cannot match on the analyzer's own output.
const HealthEventsAnalyzerAgent = "health-events-analyzer"

// HistoryProcessingStrategies are the processing strategies of the events that a history query reads. An event
// without a strategy is read too. STORE_ONLY events are never read.
var HistoryProcessingStrategies = []protos.ProcessingStrategy{
	protos.ProcessingStrategy_EXECUTE_REMEDIATION,
	protos.ProcessingStrategy_STORE_AND_ANALYSE,
}

// HealthEventHistoryQuery selects the history that a health-events-analyzer rule reads: the events of one node
// whose generatedTimestamp is from From to To, both included, in whole seconds, and that satisfy Condition. The
// store adds a base predicate that the caller cannot remove: the node, the window, no event of
// HealthEventsAnalyzerAgent, and a strategy in HistoryProcessingStrategies or none.
type HealthEventHistoryQuery struct {
	NodeName string
	From     time.Time
	To       time.Time
	// Condition is the rule's filter. Nil reads every event that the base predicate reads.
	Condition query.Condition
	// TriggerID is the record ID of the trigger. Only solo reads it, to leave the trigger out of its look-up.
	TriggerID string
}

// Validate reports a query that no store can run: one without a node, or with a window that ends before it
// starts.
func (q HealthEventHistoryQuery) Validate() error {
	if q.NodeName == "" {
		return errors.New("history query: the node name is empty")
	}

	if q.To.Unix() < q.From.Unix() {
		return fmt.Errorf("history query: the window ends at %d, before it starts at %d", q.To.Unix(), q.From.Unix())
	}

	return nil
}

// ErrIndexBuildInProgress reports that another session builds an index of the history queries now, so the index
// is not valid yet. If that build fails, it leaves an invalid index, so the caller checks again later.
var ErrIndexBuildInProgress = errors.New("another session is building the index")

// HistoryKeyKind is the field of a stored event that a HistoryKey reads.
type HistoryKeyKind int

const (
	// KeyErrorCode0 is e.errorCode[0]: null when errorCode is missing or empty.
	KeyErrorCode0 HistoryKeyKind = iota
	// KeyEntity is e.entity(T): the first value of the entities of type T, or null when there is none.
	KeyEntity
)

// HistoryKey is a field that an aggregate groups or counts by. distinct does not count a null key value, and solo
// makes no group of one. A null state key of solo is one state, as the stage rules group it today.
type HistoryKey struct {
	Kind       HistoryKeyKind
	EntityType string // for KeyEntity
}

// BurstsQuery holds the parameters of the bursts aggregate (ADR-066, "Aggregate primitives").
type BurstsQuery struct {
	// Gap is the longest time between two seconds with candidates in one burst.
	Gap time.Duration
	// StickyCodes are the error codes whose candidates continue a burst over a gap, for StickyWindow after the
	// latest sticky candidate of an earlier second.
	StickyCodes  []string
	StickyWindow time.Duration
	// SplitStickyRuns counts a burst that a sticky candidate continued over a gap once per StickyWindow, from
	// the first second of the burst, as RepeatedXIDErrorOnSameGPU does. The other bursts stay whole.
	SplitStickyRuns bool
	// Target selects the candidates that a burst counts. Nil counts every candidate.
	Target query.Condition
}

// BurstsResult is the result of the bursts aggregate: the bursts with at least one target candidate, and the
// target candidates in the latest burst.
type BurstsResult struct {
	Bursts        int64
	LatestTargets int64
}

// SoloQuery holds the parameters of the solo aggregate (ADR-066, "Aggregate primitives"). The candidates, which
// the history query selects, are grouped by GroupBy. For each group, the look-up reads the events in the window
// that satisfy Others for the group's key, except the trigger. Per StateKey, it keeps the events of the newest
// second, and the key is active when one of them satisfies Active. A group is solo when no key is active.
type SoloQuery struct {
	GroupBy  HistoryKey
	Others   func(group string) query.Condition
	StateKey HistoryKey
	Active   query.Condition
}

// Validate reports a solo query that no store can run.
func (s SoloQuery) Validate(q HealthEventHistoryQuery) error {
	if s.Others == nil || s.Active == nil {
		return errors.New("solo query: others and active are required")
	}

	if q.TriggerID == "" {
		return errors.New("solo query: the trigger's record ID is empty")
	}

	return nil
}
