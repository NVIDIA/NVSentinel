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

package annotation

import (
	"encoding/json"
	"fmt"
)

const ValidationLabelsKey = "nvsentinel.nvidia.com/validation-rule-labels"

// RuleLabels is independent of the request list. A newer quarantine can finish
// registration before an older one. Each revision carries the first baseline.
type RuleLabels map[string]RuleLabel

type RuleLabel struct {
	Value    string  `json:"value"`
	Original *string `json:"original,omitempty"` // nil if quarantine introduced the key
	Revision uint64  `json:"revision"`
}

func ReadRuleLabels(annotations map[string]string) (RuleLabels, error) {
	labels := RuleLabels{}
	if raw, ok := annotations[ValidationLabelsKey]; ok {
		if err := json.Unmarshal([]byte(raw), &labels); err != nil || len(labels) == 0 {
			return nil, fmt.Errorf("invalid %s annotation", ValidationLabelsKey)
		}
	}

	return labels, nil
}

func (labels RuleLabels) Merge(other RuleLabels) {
	for key, label := range other {
		if label.Revision > labels[key].Revision {
			labels[key] = label
		}
	}
}

func (labels RuleLabels) Store(annotations map[string]string) error {
	raw, err := json.Marshal(labels)
	if err != nil {
		return fmt.Errorf("encode validation rule labels: %w", err)
	}

	annotations[ValidationLabelsKey] = string(raw)

	return nil
}

// Restore leaves an external edit or deletion intact. The caller must compare
// and patch the same Node version, including on retry. It reports a deletion.
func (label RuleLabel) Restore(labels map[string]string, key string) bool {
	if current, ok := labels[key]; !ok || current != label.Value {
		return false
	}

	if label.Original == nil {
		delete(labels, key)
		return true
	}

	labels[key] = *label.Original

	return false
}
