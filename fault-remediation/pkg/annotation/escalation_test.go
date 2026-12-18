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
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestEscalationState_RecordsEachTierAndClears(t *testing.T) {
	ctx := context.Background()
	nodeName := "test-node"
	ladder := []string{"COMPONENT_RESET", "RESTART_BM", "CONTACT_SUPPORT"}

	m := newAttemptCountTestManager(t, nodeName)

	first := EscalationTier{Key: "fault", Ladder: ladder, Tier: 1}
	require.NoError(t, m.UpdateRemediationState(ctx, nodeName, "reset", "cr-1", "COMPONENT_RESET", &first))

	second := EscalationTier{Key: "fault", Ladder: []string{"another ladder"}, Tier: 2}
	require.NoError(t, m.UpdateRemediationState(ctx, nodeName, "restart", "cr-2", "RESTART_BM", &second))

	state, _, err := m.GetRemediationState(ctx, nodeName)
	require.NoError(t, err)

	current := state.Escalations["fault"]
	assert.Equal(t, ladder, current.Ladder, "a later tier must keep the ladder of the first tier")
	assert.Equal(t, 2, current.Tier)
	assert.Equal(t, []string{"cr-1", "cr-2"}, current.Requests)
	assert.Equal(t, "RESTART_BM", current.Action())
	assert.Equal(t, "restart", current.Group, "the CR of the current tier must be read with the group it was created for")

	// Ending the session of the groups keeps the escalation, so the annotation must stay.
	require.NoError(t, m.RemoveGroupsFromState(ctx, nodeName, []string{"reset", "restart"}))

	require.NoError(t, m.RecordEscalationTier(ctx, nodeName, EscalationTier{Key: "fault", Ladder: ladder, Tier: 3}, "", ""))

	state, _, err = m.GetRemediationState(ctx, nodeName)
	require.NoError(t, err)
	assert.Equal(t, 3, state.Escalations["fault"].Tier)
	assert.Empty(t, state.Escalations["fault"].Request(), "a CONTACT_SUPPORT tier has no CR")
	assert.Empty(t, state.Escalations["fault"].Group)

	require.NoError(t, m.EndEscalation(ctx, nodeName, "fault"))

	state, _, err = m.GetRemediationState(ctx, nodeName)
	require.NoError(t, err)
	assert.True(t, state.Escalations["fault"].Ended)

	require.NoError(t, m.ClearEscalation(ctx, nodeName, "fault"))

	_, node, err := m.GetRemediationState(ctx, nodeName)
	require.NoError(t, err)
	assert.NotContains(t, node.Annotations, AnnotationKey, "a state that holds nothing must remove the annotation")
}
