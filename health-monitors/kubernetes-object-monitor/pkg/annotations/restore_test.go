// Copyright (c) 2026, NVIDIA CORPORATION.  All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package annotations

import (
	"bytes"
	"fmt"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

func TestLoadMatchesByResource_DamagedAnnotations_IsolateNode(t *testing.T) {
	useExisting := false
	server := &envtest.Environment{UseExistingCluster: &useExisting}
	cfg, err := server.Start()
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, server.Stop()) })

	c, err := client.New(cfg, client.Options{})
	require.NoError(t, err)
	mgr := NewManager(c)
	ctx := t.Context()
	create := func(name string, annotations map[string]string) *v1.Node {
		t.Helper()
		node := &v1.Node{ObjectMeta: metav1.ObjectMeta{Name: name, Annotations: annotations}}
		require.NoError(t, c.Create(ctx, node))
		return node
	}

	source := create("source", map[string]string{AnnotationKey: `{"p/ns/moving":"source"}`})
	target := create("target", nil)
	valid := create("unrelated", map[string]string{PendingKey: `{"p/ns/other":{"worker":"worker-uid"}}`})

	for _, tc := range []struct {
		name, key, raw string
	}{
		{"broken-json", PendingKey, `{"private-content":`},
		{"null-map", PendingKey, "null"},
		{"empty-target", PendingKey, `{"p/ns/moving":{"":"private-content"}}`},
		{"empty-uid", PendingKey, `{"p/ns/moving":{"target":""}}`},
		{"null-targets", PendingKey, `{"p/ns/moving":null}`},
		{"mixed", PendingKey, fmt.Sprintf(
			`{"p/ns/bad":false,"p/ns/moving":{"unknown":1,"target":%q},"p/ns/third":{"worker":"worker-uid"}}`, target.UID)},
		{"bad-committed", AnnotationKey, "null"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw := map[string]string{AnnotationKey: fmt.Sprintf(`{"p/ns/local":%q}`, tc.name), tc.key: tc.raw}
			node := create(tc.name, raw)
			t.Cleanup(func() { assert.NoError(t, c.Delete(ctx, node)) })

			var logs bytes.Buffer
			original := slog.Default()
			slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
			t.Cleanup(func() { slog.SetDefault(original) })

			state, err := mgr.LoadMatchesByResource(ctx, c)
			require.NoError(t, err)
			require.Contains(t, logs.String(), tc.name)
			require.Contains(t, logs.String(), tc.key)
			require.NotContains(t, logs.String(), "private-content")
			require.NotContains(t, logs.String(), "p/ns/")
			require.Equal(t, []Match{{Name: "worker", UID: "worker-uid", PendingOn: valid.Name}}, state["p/ns/other"])
			moving := []Match{{Name: source.Name, UID: source.UID}}
			if tc.name == "mixed" {
				moving = append(moving, Match{Name: target.Name, UID: target.UID, PendingOn: node.Name})
				require.Equal(t, []Match{{Name: "worker", UID: "worker-uid", PendingOn: node.Name}}, state["p/ns/third"])
			}
			require.ElementsMatch(t, moving, state["p/ns/moving"])
			require.NotContains(t, state, "p/ns/bad")
			if tc.key == PendingKey {
				require.Equal(t, []Match{{Name: node.Name, UID: node.UID}}, state["p/ns/local"])
			}

			same, err := mgr.SameTarget(ctx, Match{Name: node.Name, UID: node.UID})
			require.Error(t, err)
			require.False(t, same)
			require.Error(t, mgr.RemoveMatchForUID(ctx, node.Name, "p/ns/local", node.UID))
			require.Error(t, mgr.AddMatch(ctx, node.Name, "p/ns/new", node.Name))
			require.Error(t, mgr.FinishMove(ctx, "p/ns/moving", Match{Name: target.Name, UID: target.UID, PendingOn: node.Name}))

			current := &v1.Node{}
			require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(node), current))
			require.Equal(t, raw, current.Annotations)
			require.Equal(t, node.ResourceVersion, current.ResourceVersion)
			require.NoError(t, mgr.AddMatchForUID(ctx, target.Name, "p/ns/other", target.Name, target.UID))
			require.NoError(t, mgr.RemoveMatchForUID(ctx, target.Name, "p/ns/other", target.UID))
		})
	}
}
