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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestHandoffAnnotation(t *testing.T) {
	creating := Handoff{NodeUID: "node", Session: "s", RecoveryID: "recovery", RequestName: "new",
		State: Creating, Tests: []string{"basic"}, Snapshot: Snapshot("fault")}
	confirmed := Handoff{NodeUID: "node", Session: "prev", RecoveryID: "first", RequestName: "old",
		State: Confirmed, Tests: []string{"basic"}, RequestUID: "uid"}
	suspended := Handoff{NodeUID: "node", Session: "s", RecoveryID: "h", RequestName: "paused",
		State: Suspended, Tests: []string{"extended"}, Resumed: []string{"h2", "h3"}}
	annotations := map[string]string{ValidationSessionKey: "keep"}
	h := Handoffs{Entries: []Handoff{creating, confirmed, suspended}}
	require.NoError(t, h.Store(annotations))
	got, err := ReadHandoffs(annotations[HandoffKey])
	require.NoError(t, err)
	require.Equal(t, h, got)
	assert.Equal(t, "recovery", got.Entries[0].CurrentRecovery())
	assert.Equal(t, "h3", got.Entries[2].CurrentRecovery())
	assert.NotEqual(t, creating.Snapshot, Snapshot("new fault"))

	require.NoError(t, Handoffs{}.Store(annotations))
	assert.Equal(t, map[string]string{ValidationSessionKey: "keep"}, annotations)
	empty, err := ReadHandoffs(annotations[HandoffKey])
	require.NoError(t, err)
	assert.Empty(t, empty.Entries)
}

func TestRejectInvalidHandoffs(t *testing.T) {
	for _, raw := range []string{"{", "null", `{"entries":[]}`} {
		_, err := ReadHandoffs(raw)
		require.Error(t, err, raw)
	}

	for name, invalidate := range map[string]func(*Handoff){
		"missing node":        func(e *Handoff) { e.NodeUID = "" },
		"missing session":     func(e *Handoff) { e.Session = "" },
		"missing recovery":    func(e *Handoff) { e.RecoveryID = "" },
		"missing tests":       func(e *Handoff) { e.Tests = nil },
		"missing name":        func(e *Handoff) { e.RequestName = "" },
		"duplicate name":      func(e *Handoff) { e.RequestName = "previous" },
		"missing snapshot":    func(e *Handoff) { e.State = Creating },
		"missing request UID": func(e *Handoff) { e.State = Confirmed },
		"unknown state":       func(e *Handoff) { e.State = "unknown" },
	} {
		t.Run(name, func(t *testing.T) {
			prev := Handoff{NodeUID: "node", Session: "s", RecoveryID: "h", RequestName: "previous",
				State: Suspended, Tests: []string{"basic"}}
			next := prev
			next.RequestName = "next"
			invalidate(&next)
			a := map[string]string{}
			require.NoError(t, Handoffs{Entries: []Handoff{prev, next}}.Store(a))
			_, err := ReadHandoffs(a[HandoffKey])
			require.Error(t, err)
		})
	}
}

func TestValidationLabelSnapshot(t *testing.T) {
	annotations := map[string]string{}
	original := "normal"
	labels := RuleLabels{"fault": {Value: "held", Original: &original, Revision: 1}}
	entry := Handoff{NodeUID: "node", Session: "s", RecoveryID: "h", RequestName: "vr", RequestUID: "uid",
		State: Confirmed, Tests: []string{"basic"}, Labels: labels}
	s := LabelSnapshot{Labels: labels}
	s.Track(entry)
	require.NoError(t, s.Store(annotations))
	got, err := ReadLabelSnapshot(annotations)
	require.NoError(t, err)
	require.Len(t, got.Pending, 1)
	require.Empty(t, got.Pending[0].Labels)
	got.Accept(entry.RequestName)
	require.NoError(t, got.Store(annotations))
	require.NoError(t, SetLabelCleanup(annotations, true))
	got, err = ReadLabelSnapshot(annotations)
	require.NoError(t, err)
	require.Empty(t, got.Pending)
	require.True(t, got.CleanupPending)

	node := map[string]string{"fault": "held"}
	got.Labels["fault"].Restore(node, "fault")
	assert.Equal(t, original, node["fault"])
	node["fault"] = "maintenance"
	got.Labels["fault"].Restore(node, "fault")
	assert.Equal(t, "maintenance", node["fault"])
	require.NoError(t, LabelSnapshot{}.Store(annotations))
	assert.NotContains(t, annotations, ValidationLabelsKey)

	s.Track(entry)
	require.NoError(t, s.Store(annotations))
	_, err = ReadLabelSnapshot(annotations)
	require.Error(t, err, "duplicate request identity must block cleanup")
}
