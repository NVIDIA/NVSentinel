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

package validation

import (
	"context"
	"maps"
	"testing"
	"text/template"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"

	a "github.com/nvidia/nvsentinel/commons/pkg/annotation"
	"github.com/nvidia/nvsentinel/commons/pkg/templates"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/coldstart"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/common"
)

func TestHandoffTemplateTests(t *testing.T) {
	node := &corev1.Node{Name: "node", UID: "uid"}
	entry := a.Handoff{RecoveryID: "h", Tests: []string{"basic", "extended"}}
	for _, tc := range []struct {
		name  string
		tests []any
		valid bool
	}{
		{"missing tests", nil, false},
		{"empty tests", []any{}, false},
		{"same tests reordered", []any{"extended", "basic"}, true},
		{"incomplete", []any{"basic"}, false},
		{"extra", []any{"basic", "extended", "other"}, false},
		{"malformed", []any{42}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spec := map[string]any{"nodes": []any{map[string]any{"name": node.Name}}}
			if tc.tests != nil {
				spec["tests"] = tc.tests
			}
			obj := &unstructured.Unstructured{Object: map[string]any{"spec": spec}}
			obj.SetUID("request")
			obj.SetAnnotations(map[string]string{a.RecoveryKey: entry.RecoveryID})
			templates.SetNodeOwnerRef(obj, node)
			err := validateRequest(obj, node, entry)
			if tc.valid {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, "spec.tests")
				require.True(t, coldstart.IsPermanentError(err))
			}
		})
	}
}

func TestPrepareHandoff_InvalidTargetsRejectedBeforeStaging(t *testing.T) {
	const tmpl = `metadata: {name: request}
spec:
  nodes: `
	for _, nodes := range []string{"[]", "[{name: other}]", "[{name: node}, {name: other}]"} {
		t.Run(nodes, func(t *testing.T) {
			// No client is needed: an invalid template must not reach the API.
			c := ValidationClient{resourceTemplate: template.Must(template.New("request").Parse(tmpl + nodes))}
			n := &corev1.Node{Name: "node", UID: "uid"}
			_, err := c.PrepareHandoff(t.Context(), n, nil, []string{"basic"}, "s", "h", "", "")
			require.ErrorContains(t, err, "must target only node")
			require.True(t, coldstart.IsPermanentError(err))
		})
	}
}

func TestHandoffSelectedTests(t *testing.T) {
	const tmpl = "metadata: {name: request}\nspec:\n  nodes: [{name: node}]\n"
	n := &corev1.Node{Name: "node", UID: "uid"}
	for _, field := range []string{"", "  tests: []"} {
		c := ValidationClient{resourceTemplate: template.Must(template.New("request").Parse(tmpl + field))}
		for _, tests := range [][]string{{"basic"}, {"basic", "extended"}} {
			obj, err := c.renderHandoff(n, tests, "session", "", "")
			require.NoError(t, err)
			got, _, err := unstructured.NestedStringSlice(obj.Object, "spec", "tests")
			require.NoError(t, err)
			require.Equal(t, tests, got)
		}
	}

	c := ValidationClient{resourceTemplate: template.Must(template.New("request").Parse(tmpl + "  tests: [other]"))}
	_, err := c.renderHandoff(n, []string{"basic"}, "session", "", "")
	require.True(t, coldstart.IsPermanentError(err))
}

func TestHandoffDrainAdmission(t *testing.T) {
	n := &corev1.Node{Name: "node", UID: "uid", Annotations: map[string]string{}}
	h := a.Handoffs{Entries: []a.Handoff{{
		NodeUID: n.UID, RequestName: "vr", RecoveryID: "h", State: a.Suspended,
		Session: sessionID([]string{"a"}), Tests: []string{"basic"},
	}}}
	require.NoError(t, h.Store(n.Annotations))
	var checked []string
	drained := false
	c := ValidationClient{eventHandoff: true, fullyDrained: func(_ context.Context, _ string, events []*protos.HealthEvent) (bool, error) {
		for _, e := range events {
			checked = append(checked, e.Id)
		}
		return drained, nil
	}}
	const original = `{"id":"a","tests":["basic"]}`
	tests, _, err := c.FetchValidationTestsFromQuarantineSession(t.Context(), n, "["+original+"]")
	require.NoError(t, err)
	require.Equal(t, []string{"basic"}, tests)
	require.Empty(t, checked, "the original drain record may have expired")

	const expanded = "[" + original + `,{"id":"b","tests":["extended"]}]`
	for _, sources := range []string{expanded, `[{"id":"b","tests":["basic"]}]`, `[{"id":"a","tests":["extended"]}]`} {
		checked = nil
		_, _, err = c.FetchValidationTestsFromQuarantineSession(t.Context(), n, sources)
		require.Error(t, err, "a pending handoff must not fall through to uncordon")
		require.NotEmpty(t, checked)
	}
	checked = nil
	drained = true
	tests, _, err = c.FetchValidationTestsFromQuarantineSession(t.Context(), n, expanded)
	require.NoError(t, err)
	require.Equal(t, []string{"a", "b"}, checked)
	require.Equal(t, []string{"basic", "extended"}, tests)
}

func TestHandoffLabels_OutOfOrderRegistration(t *testing.T) {
	const key = common.QuarantineHealthEventAppliedLabelsAnnotationKey
	n := &corev1.Node{}
	n.Annotations = map[string]string{key: `[{"key":"fault","value":"X","original":"normal"}]`}
	first, err := handoffLabels(n, a.Handoffs{})
	require.NoError(t, err)
	require.Equal(t, "normal", *first["fault"].Original)

	// The second quarantine ends while the first request is still pending.
	pending := a.Handoffs{Entries: []a.Handoff{{State: a.Confirmed, Labels: first}}}
	n.Annotations[key] = `[{"key":"fault","value":"Y","original":"X"},{"key":"legacy","value":"unknown"}]`
	second, err := handoffLabels(n, pending)
	require.NoError(t, err)
	require.NotContains(t, second, "legacy")
	require.Greater(t, second["fault"].Revision, first["fault"].Revision)

	// Registration in reverse order, with a restart in between.
	require.NoError(t, second.Store(n.Annotations))
	held, err := a.ReadRuleLabels(n.Annotations)
	require.NoError(t, err)
	held.Merge(first)
	require.Equal(t, "Y", held["fault"].Value)
	require.Equal(t, "normal", *held["fault"].Original)
	third, err := handoffLabels(n, a.Handoffs{})
	require.NoError(t, err)
	require.Greater(t, third["fault"].Revision, second["fault"].Revision)
	require.Equal(t, "normal", *third["fault"].Original)
}

func TestSuspendedHandoff(t *testing.T) {
	c := &ValidationClient{eventHandoff: true}
	for _, additional := range []bool{false, true} {
		name := "same tests"
		if additional {
			name = "additional tests"
		}
		t.Run(name, func(t *testing.T) {
			n := &corev1.Node{}
			n.UID = "node"
			expected := map[string]string{common.QuarantineHealthEventAnnotationKey: "same-gpu"}
			n.Annotations = maps.Clone(expected)
			entry := a.Handoff{NodeUID: n.UID, Session: "s", RecoveryID: "h", RequestName: "b", State: a.Creating,
				Tests: []string{"basic"}, Snapshot: a.Snapshot("same-gpu")}
			first, err := stage(n, expected, entry)
			require.NoError(t, err)
			require.NoError(t, c.CheckRecovery(n, "h"))
			retry, err := stage(n, expected, entry)
			require.NoError(t, err)
			require.Equal(t, first, retry)
			first[0].RequestUID = "uid-b"
			require.NoError(t, Suspend(n))
			require.ErrorIs(t, c.CheckRecovery(n, "h"), ErrObsoleteRecovery)
			require.NotContains(t, n.Annotations, common.QuarantineHealthEventAnnotationKey)
			n.Annotations[common.QuarantineHealthEventAnnotationKey] = "same-gpu"
			require.Error(t, confirm(n, expected, first))
			_, err = stage(n, expected, entry)
			require.Error(t, err)
			entry.RecoveryID = "h2"
			entry.Position = &a.RecoveryPosition{ID: "h2", CreatedAt: time.Now().UTC(), CheckName: "check"}
			count := 1
			if additional {
				entry.Session = "s2"
				entry.RequestName = "bc"
				entry.Tests = []string{"basic", "extra"}
				count = 2
			}
			resumed, err := stage(n, expected, entry)
			require.NoError(t, err)
			require.ErrorIs(t, c.CheckRecovery(n, "h"), ErrObsoleteRecovery)
			require.NoError(t, c.CheckRecovery(n, "h2"))
			require.Len(t, resumed, count)
			require.Equal(t, "h", resumed[0].RecoveryID)
			require.Equal(t, "h2", resumed[0].CurrentRecovery())
			require.Equal(t, entry.Position, resumed[0].Position)
			require.Error(t, confirm(n, expected, first))
			for i := range resumed {
				resumed[i].RequestUID = types.UID("uid-" + resumed[i].RequestName)
			}
			require.NoError(t, confirm(n, expected, resumed))
			require.ErrorIs(t, c.CheckRecovery(n, "h"), ErrObsoleteRecovery)
			require.ErrorIs(t, c.CheckRecovery(n, "h2"), ErrObsoleteRecovery)
			require.NoError(t, c.CheckRecovery(n, "other"))
			replacement := n.DeepCopy()
			replacement.UID = "replacement"
			require.ErrorContains(t, c.CheckRecovery(replacement, "h2"), "node replaced")
			h, err := a.ReadHandoffs(n.Annotations[a.HandoffKey])
			require.NoError(t, err)
			require.Len(t, h.Entries, count)
			for _, e := range h.Entries {
				require.Equal(t, a.Confirmed, e.State)
				require.Nil(t, e.Position)
			}
		})
	}
}
