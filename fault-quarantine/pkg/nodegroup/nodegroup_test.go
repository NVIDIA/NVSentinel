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

package nodegroup

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/nvidia/nvsentinel/commons/pkg/ruleset"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/config"
)

func node(name string, labels map[string]string) *corev1.Node {
	return &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels}}
}

// labelRule returns a rule that matches a node whose label key has the given value.
func labelRule(key, value string) string {
	return `"` + key + `" in node.metadata.labels && node.metadata.labels["` + key + `"] == "` + value + `"`
}

func withPriority(priority int) func(*config.NodeGroup) {
	return func(g *config.NodeGroup) { g.Priority = priority }
}

func mustNew(t *testing.T, groups ...config.NodeGroup) *Set {
	t.Helper()

	set, err := New(groups)
	require.NoError(t, err)

	return set
}

func place(t *testing.T, set *Set, n *corev1.Node) string {
	t.Helper()

	got, err := set.Place(n)
	require.NoError(t, err)

	return got
}

// The shared evaluator has the tests of the order of the groups and of the match lists.
// This test shows that Place and Names use it for the enabled groups.
func TestPlace_DisabledGroupWithTheHighestPriority_IsSkipped(t *testing.T) {
	set := mustNew(t,
		group("first", withRule(labelRule("type", "lpu")), withPriority(1)),
		group("off", withRule(labelRule("type", "lpu")), withPriority(10), disabled),
		group("second", withRule(labelRule("type", "lpu")), withPriority(5)),
	)

	assert.Equal(t, []string{"second", "first"}, set.Names())
	assert.Equal(t, "second", place(t, set, node("n1", map[string]string{"type": "lpu"})))
}

func TestPlace_NoGroupMatches_ReturnsDefaultGroup(t *testing.T) {
	set := mustNew(t, group("lpu", withRule(labelRule("type", "lpu"))))

	assert.Equal(t, DefaultGroup, place(t, set, node("n1", map[string]string{"type": "gpu"})))
	assert.Equal(t, DefaultGroup, place(t, set, node("n2", map[string]string{})))
}

// A node with no labels map, or with no annotations map, has no key of that map. A rule
// that tests for a key before it reads the key gives no match for such a node, and not a
// rule error. Without this, a rule that Validate accepts fails for each node that has no
// annotations.
func TestPlace_NodeWithNoMetadataMap_IsNoMatch(t *testing.T) {
	const annotationKeyTest = `"example.com/pool" in node.metadata.annotations && ` +
		`node.metadata.annotations["example.com/pool"] == "a"`

	withAnnotation := node("with-annotation", map[string]string{"type": "lpu"})
	withAnnotation.Annotations = map[string]string{"example.com/pool": "a"}

	onlyAnnotations := node("only-annotations", nil)
	onlyAnnotations.Annotations = map[string]string{"example.com/pool": "a"}

	tests := []struct {
		name  string
		group config.NodeGroup
		node  *corev1.Node
		want  string
	}{
		{
			name:  "label rule, node with no labels map",
			group: group("lpu", withRule(labelRule("type", "lpu"))),
			node:  node("no-labels", nil),
			want:  DefaultGroup,
		},
		{
			name:  "label rule, node with an annotations map and no labels map",
			group: group("lpu", withRule(labelRule("type", "lpu"))),
			node:  onlyAnnotations,
			want:  DefaultGroup,
		},
		{
			name:  "annotation rule, node with no annotations map",
			group: group("pool", withRule(annotationKeyTest)),
			node:  node("no-annotations", map[string]string{"type": "lpu"}),
			want:  DefaultGroup,
		},
		{
			name:  "annotation rule that tests for the map first, node with no annotations map",
			group: group("pool", withRule("has(node.metadata.annotations) && "+annotationKeyTest)),
			node:  node("no-annotations", map[string]string{"type": "lpu"}),
			want:  DefaultGroup,
		},
		{
			name:  "annotation rule, node with the annotation",
			group: group("pool", withRule(annotationKeyTest)),
			node:  withAnnotation,
			want:  "pool",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.NoError(t, Validate([]config.NodeGroup{tt.group}))

			hadLabels, hadAnnotations := tt.node.Labels != nil, tt.node.Annotations != nil

			assert.Equal(t, tt.want, place(t, mustNew(t, tt.group), tt.node))

			// The node can be an object of a shared cache, which Place must not change.
			assert.Equal(t, hadLabels, tt.node.Labels != nil, "Place changed the labels map of the node")
			assert.Equal(t, hadAnnotations, tt.node.Annotations != nil, "Place changed the annotations map of the node")
		})
	}
}

// failsAtRunTime passes the validation, and it fails for a node whose rank label is
// empty: the division by zero is an evaluation error. A node with no rank label does not
// match.
const failsAtRunTime = `"rank" in node.metadata.labels && 1 / size(node.metadata.labels["rank"]) > 0`

// A rule error before a group wins gives no group. The node does not fall through to a
// group of lower priority.
func TestPlace_RuleErrorBeforeAWinner_ReturnsPlacementError(t *testing.T) {
	set := mustNew(t,
		group("broken", withRule(failsAtRunTime), withPriority(10)),
		group("lpu", withRule(labelRule("type", "lpu")), withPriority(1)),
	)

	got, err := set.Place(node("n1", map[string]string{"type": "lpu", "rank": ""}))
	assert.Empty(t, got)

	var placementErr *PlacementError
	require.ErrorAs(t, err, &placementErr)
	assert.Equal(t, "broken", placementErr.Group)
	assert.Equal(t, "n1", placementErr.Node)
	require.ErrorIs(t, err, placementErr.Err)
	// The rule has the name that it has in an error of the shared rule set package.
	assert.ErrorContains(t, err, "match.all[0]")

	// The rule fails for one node only. Each other node is placed.
	assert.Equal(t, "lpu", place(t, set, node("n2", map[string]string{"type": "lpu"})))
	assert.Equal(t, "broken", place(t, set, node("n3", map[string]string{"rank": "3"})))
}

func TestPlace_NilNode_ReturnsPlacementError(t *testing.T) {
	set := mustNew(t, group("lpu", withRule(labelRule("type", "lpu"))))

	got, err := set.Place(nil)
	assert.Empty(t, got)
	require.ErrorIs(t, err, ruleset.ErrMissingInput)

	var placementErr *PlacementError

	require.ErrorAs(t, err, &placementErr)
	// The error has no node group and no node, and its text does not show empty names.
	require.EqualError(t, err, "missing rule input: the node is nil")
}

func TestNew_GroupNotValid_ReturnsError(t *testing.T) {
	_, err := New([]config.NodeGroup{group("default")})

	require.ErrorContains(t, err, "reserved")
}

func TestEmpty_NilSetOrNoEnabledGroup_ReturnsTrue(t *testing.T) {
	set := mustNew(t)
	assert.True(t, set.Empty())
	assert.Equal(t, DefaultGroup, place(t, set, node("n1", nil)))

	var nilSet *Set
	assert.True(t, nilSet.Empty())
	assert.Nil(t, nilSet.Names())
	assert.Equal(t, DefaultGroup, place(t, nilSet, node("n1", nil)))
}

// Node groups are set when the list has one entry or more, enabled or not.
func TestConfigured_NoGroupsOrDisabledOnly_ReportsWhetherGroupsAreSet(t *testing.T) {
	assert.False(t, mustNew(t).Configured())

	var nilSet *Set
	assert.False(t, nilSet.Configured())

	set := mustNew(t, group("off", withRule(labelRule("type", "lpu")), disabled))
	assert.True(t, set.Configured())
	assert.True(t, set.Empty())
	assert.Equal(t, DefaultGroup, place(t, set, node("n1", map[string]string{"type": "lpu"})))
}
