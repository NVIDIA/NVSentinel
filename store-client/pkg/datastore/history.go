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
