// Copyright (c) 2025, NVIDIA CORPORATION.  All rights reserved.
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

package customdrain

import (
	"fmt"
	"strings"

	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
)

const NodeNameLabelKey = "nvsentinel.nvidia.com/node-name"

// TemplateData holds the values that the drain template renders. EventID is the record ID of the health event, and
// HealthEvent.Id holds the same value.
type TemplateData struct {
	HealthEvent *protos.HealthEvent
	EventID     string
	PodsToDrain map[string][]string
}

func GenerateCRName(nodeName, eventID string) string {
	return fmt.Sprintf("drain-%s-%s", nodeName, eventID)
}

// EventIDOf returns the event ID that GenerateCRName put into crName, a custom drain of the node. It is false when
// crName does not start with the prefix that GenerateCRName gives the node, or has no event ID.
func EventIDOf(nodeName, crName string) (string, bool) {
	eventID, ok := strings.CutPrefix(crName, GenerateCRName(nodeName, ""))
	if !ok || eventID == "" {
		return "", false
	}

	return eventID, true
}
