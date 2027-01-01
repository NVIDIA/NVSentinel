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
	"time"

	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
)

// AnalyzerEventQuery selects health events that health-events-analyzer published: the events of one node whose
// agent is HealthEventsAnalyzerAgent and whose check name is CheckName, the name of the rule. Annotation recovery
// reads them.
type AnalyzerEventQuery struct {
	NodeName  string
	CheckName string
	// HealthyOnly selects only healthy events.
	HealthyOnly bool
	// Metadata selects the events whose metadata holds each key with its value.
	Metadata map[string]string
}

// Validate reports a query without a node or a check name.
func (q AnalyzerEventQuery) Validate() error {
	if q.NodeName == "" {
		return errors.New("analyzer event query: the node name is empty")
	}

	if q.CheckName == "" {
		return errors.New("analyzer event query: the check name is empty")
	}

	return nil
}

// AnalyzerHealthEvent is one health event that ScanAnalyzerHealthEvents reads, and the time when it was stored.
type AnalyzerHealthEvent struct {
	HealthEvent *protos.HealthEvent
	CreatedAt   time.Time
}
