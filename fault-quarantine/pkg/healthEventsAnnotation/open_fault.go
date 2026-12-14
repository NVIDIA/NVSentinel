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

package healthEventsAnnotation

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"github.com/nvidia/nvsentinel/commons/pkg/annotation"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
)

// HoldsOpenFault reports whether the map holds an open fault of a NodeHealth object, as fault-quarantine decides it
// in Kubernetes mode (ADR-067). objectID is the UID of the object, and seq is the seq of the fault. Each event ID of
// the object is the UID, a dash and a seq. An entry with another recommended action holds its key only when its ID
// has objectID and a seq at or above seq. So the map holds a fault with a changed action only after fault-quarantine
// records it. A nil map holds nothing.
func (he *HealthEventsAnnotationMap) HoldsOpenFault(objectID string, seq int64, event *protos.HealthEvent) bool {
	if he == nil || objectID == "" {
		return false
	}

	return he.Holds(event, AtLeastAsNew(objectID, seq))
}

// AtLeastAsNew returns a check that reports whether an annotation entry is an entry of the NodeHealth object objectID
// with a seq at or above seq. A join of fault-quarantine keeps such an entry with another action, so an older fault
// does not take its key.
func AtLeastAsNew(objectID string, seq int64) func(entry *protos.HealthEvent) bool {
	return func(entry *protos.HealthEvent) bool {
		rest, ok := strings.CutPrefix(entry.GetId(), objectID+"-")
		entrySeq, err := strconv.ParseInt(rest, 10, 64)

		return ok && err == nil && entrySeq >= seq
	}
}

// ParseHeldFaults parses the value of the quarantineHealthEvent annotation for HoldsOpenFault. fault-quarantine writes
// an array of events. An empty value gives a nil map, which holds nothing.
func ParseHeldFaults(value string) (*HealthEventsAnnotationMap, error) {
	if annotation.IsEmptyValue(value) {
		return nil, nil
	}

	held := NewHealthEventsAnnotationMap()
	if err := json.Unmarshal([]byte(value), held); err != nil {
		return nil, fmt.Errorf("parse the quarantine annotation: %w", err)
	}

	return held, nil
}
