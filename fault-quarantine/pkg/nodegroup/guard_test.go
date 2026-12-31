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
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/nvidia/nvsentinel/commons/pkg/ruleset"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/config"
)

// guardNodes returns nodes that have each combination of the label keys a, b and h, with
// each of four sets of annotations. A rule that can read a key that a node does not have
// fails for one of them or more.
func guardNodes() []*corev1.Node {
	labels := []struct{ key, value string }{{"a", "x"}, {"b", "1"}, {"h", "1"}}
	annotations := []map[string]string{{}, {"k": "v"}, {"a": "1"}, {"pool": "a"}}

	var nodes []*corev1.Node

	for combination := range 1 << len(labels) {
		for index, nodeAnnotations := range annotations {
			nodeLabels := map[string]string{}

			for bit, label := range labels {
				if combination&(1<<bit) != 0 {
					nodeLabels[label.key] = label.value
				}
			}

			nodes = append(nodes, &corev1.Node{ObjectMeta: metav1.ObjectMeta{
				Name:        fmt.Sprintf("node-%d-%d", combination, index),
				Labels:      nodeLabels,
				Annotations: nodeAnnotations,
			}})
		}
	}

	return nodes
}

// failsForAMissingKey reports whether the expression gives a "no such key" error for one of
// the nodes. It is the behavior that the check must predict.
func failsForAMissingKey(t *testing.T, expression string, nodes []*corev1.Node) bool {
	t.Helper()

	// The rule is compiled with no validation, because New refuses a rule that the check
	// refuses.
	evaluator, err := ruleset.Compile(entriesOf([]config.NodeGroup{group("g", withRule(expression))}))
	require.NoError(t, err, expression)

	set := &Set{evaluator: evaluator, configured: true}

	for _, n := range nodes {
		if _, err := set.Place(n); err != nil && strings.Contains(err.Error(), "no such key") {
			return true
		}
	}

	return false
}

// The check accepts a read of a label or annotation key only when a test for the key
// protects the read. A test protects a read when the expression cannot evaluate the read
// to an error that decides its result while the node does not have the key.
func TestUnguardedKeys_Expressions_ReturnsTheKeysReadWithNoTest(t *testing.T) {
	const (
		labels      = "node.metadata.labels"
		annotations = "node.metadata.annotations"
	)

	tests := []struct {
		name       string
		expression string
		// want is the list of the keys with no protection, as "labels/a". Empty means
		// that the check accepts the expression.
		want []string
	}{
		// A test protects the read.
		{name: "test and read", expression: `"a" in L && L["a"] == "x"`},
		{name: "read and test", expression: `L["a"] == "x" && "a" in L`},
		{name: "test with has", expression: `has(L.a) && L["a"] == "x"`},
		{name: "test with has, read as a field", expression: `has(L.a) && L.a == "x"`},
		{name: "index form of the path", expression: `"a" in node["metadata"]["labels"] && node["metadata"]["labels"]["a"] == "x"`},
		{name: "conditional, read in the true branch", expression: `"a" in L ? L["a"] == "x" : false`},
		{name: "conditional as a value", expression: `("a" in L ? L["a"] : "none") == "x"`},
		{name: "negated test, read in the false branch", expression: `!("a" in L) ? false : L["a"] == "x"`},
		{name: "no test or the read", expression: `!("a" in L) || L["a"] != "false"`},
		{name: "not of test and read", expression: `!("a" in L && L["a"] == "false")`},
		{
			name:       "two negated pairs",
			expression: `!("a" in L && L["a"] == "false") && !("b" in L && L["b"] == "false")`,
		},
		{name: "test and two reads in an or", expression: `"a" in L && (L["a"] == "x" || L["a"] == "y")`},
		{
			name:       "two tests and two reads",
			expression: `("a" in L && "h" in L) && (L["h"] == "1" || L["a"] == "x")`,
		},
		{
			name:       "chain of tests and reads",
			expression: `"a" in L && L["a"].startsWith("x") && "b" in L && L["b"] in ["1", "2"]`,
		},
		{
			name:       "one pair or another pair",
			expression: `("a" in L && L["a"] == "x") || ("b" in L && L["b"] == "y")`,
		},
		{name: "annotation", expression: `"k" in A && A["k"] == "v"`},
		{name: "read in a macro under a test", expression: `"a" in L && ["x", "y"].exists(v, L["a"] == v)`},
		{name: "no key read", expression: `node.metadata.name.startsWith("node-")`},

		// No test protects the read.
		{name: "no test", expression: `L["a"] == "x"`, want: []string{"labels/a"}},
		{name: "no test, read as a field", expression: `A.pool == "a"`, want: []string{"annotations/pool"}},
		{name: "test or read", expression: `"a" in L || L["a"] == "x"`, want: []string{"labels/a"}},
		{
			name:       "missing parentheses",
			expression: `"a" in L && L["a"] == "x" || L["a"] == "y"`,
			want:       []string{"labels/a"},
		},
		{name: "negated test and read", expression: `!("a" in L) && L["a"] == "x"`, want: []string{"labels/a"}},
		{
			name:       "conditional, read in the false branch",
			expression: `"a" in L ? true : L["a"] == "x"`,
			want:       []string{"labels/a"},
		},
		{
			name:       "read in the condition of a conditional",
			expression: `L["a"] == "x" ? "a" in L : false`,
			want:       []string{"labels/a"},
		},
		{
			name:       "test of one of two keys",
			expression: `("a" in L || "h" in L) && L["a"] == "x"`,
			want:       []string{"labels/a"},
		},
		{
			name:       "test inside a macro",
			expression: `["z"].exists(k, "a" in L) || L["a"] == "x"`,
			want:       []string{"labels/a"},
		},
		{name: "test of a different key", expression: `"a" in L && L["b"] == "x"`, want: []string{"labels/b"}},
		{
			name:       "test of the same key in the other map",
			expression: `"a" in A && L["a"] == "x"`,
			want:       []string{"labels/a"},
		},
		{
			name:       "two reads, one with a test",
			expression: `"a" in L && L["a"] == "x" && L["b"] == "1" && A["k"] == "v"`,
			want:       []string{"annotations/k", "labels/b"},
		},
	}

	nodes := guardNodes()

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			expression := strings.NewReplacer("L", labels, "A", annotations).Replace(tt.expression)

			unguarded, err := unguardedKeys(expression)
			require.NoError(t, err)

			got := make([]string, 0, len(unguarded))
			for _, read := range unguarded {
				got = append(got, read.field+"/"+read.key)
			}

			assert.Equal(t, strings.Join(tt.want, ","), strings.Join(got, ","), expression)

			// The table must agree with the evaluation: an expression that the check must
			// accept gives no missing key error on a node, and each other one gives it.
			assert.Equal(t, len(tt.want) > 0, failsForAMissingKey(t, expression, nodes),
				"%s: a missing key error on a node must agree with the table", expression)
		})
	}
}

func TestUnguardedKeys_ExpressionDoesNotParse_ReturnsError(t *testing.T) {
	_, err := unguardedKeys(`"a" in node.metadata.labels &&`)
	require.Error(t, err)
}
