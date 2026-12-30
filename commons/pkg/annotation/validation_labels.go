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
	"slices"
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

// LabelSnapshot outlives individual requests. Pending retains the identity of
// confirmed requests until a label-aware lifecycle-manager accepts them.
type LabelSnapshot struct {
	Labels         RuleLabels `json:"labels"`
	Pending        []Handoff  `json:"pending,omitempty"`
	CleanupPending bool       `json:"cleanupPending,omitempty"`
}

func ReadLabelSnapshot(annotations map[string]string) (LabelSnapshot, error) {
	s := LabelSnapshot{Labels: RuleLabels{}}
	if raw, ok := annotations[ValidationLabelsKey]; ok {
		if err := json.Unmarshal([]byte(raw), &s); err != nil || len(s.Labels) == 0 {
			return LabelSnapshot{}, fmt.Errorf("invalid %s annotation", ValidationLabelsKey)
		}

		seen := make(map[string]bool, len(s.Pending))
		for _, e := range s.Pending {
			if e.State != Confirmed || !e.validIdentity() || !e.validState() || seen[e.RequestName] {
				return LabelSnapshot{}, fmt.Errorf("invalid label handoff for %q", e.RequestName)
			}

			seen[e.RequestName] = true
		}
	}

	return s, nil
}

// A v1.38 controller can rewrite the handoff list without the label records,
// or consume a confirmed entry entirely. Keep its identity, not a second copy
// of the labels, so the new controller can verify the same request.
func (s *LabelSnapshot) Track(entry Handoff) {
	entry.Labels = nil
	s.Pending = append(s.Pending, entry)
	s.CleanupPending = false
}

func (s *LabelSnapshot) Accept(name string) {
	s.Pending = slices.DeleteFunc(s.Pending, func(e Handoff) bool { return e.RequestName == name })
}

// SetLabelCleanup changes only the retry marker, never the baseline.
func SetLabelCleanup(annotations map[string]string, pending bool) error {
	if annotations[ValidationLabelsKey] == "" {
		return nil
	}

	s, err := ReadLabelSnapshot(annotations)
	if err != nil || s.CleanupPending == pending {
		return err
	}

	s.CleanupPending = pending

	return s.Store(annotations)
}

func (labels RuleLabels) Merge(other RuleLabels) {
	for key, label := range other {
		if label.Revision > labels[key].Revision {
			labels[key] = label
		}
	}
}

func (s LabelSnapshot) Store(annotations map[string]string) error {
	if len(s.Labels) == 0 {
		delete(annotations, ValidationLabelsKey)
		return nil
	}

	raw, err := json.Marshal(s)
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
