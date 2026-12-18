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

package lambda

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

func TestNewNodeInformer_ProviderIDSetAfterJoin_MapsNode(t *testing.T) {
	testEnv := &envtest.Environment{}

	cfg, err := testEnv.Start()
	require.NoError(t, err)

	t.Cleanup(func() {
		require.NoError(t, testEnv.Stop())
	})

	client, err := kubernetes.NewForConfig(cfg)
	require.NoError(t, err)

	nodes := client.CoreV1().Nodes()

	_, err = nodes.Create(t.Context(), nodeWithProviderID("node-a", ""), metav1.CreateOptions{})
	require.NoError(t, err)

	ni, err := NewNodeInformer(client)
	require.NoError(t, err)

	ni.Start(t.Context())

	_, mapped := ni.GetNodeName("uuid-a")
	require.False(t, mapped)

	patch := []byte(`{"spec":{"providerID":"lambda://uuid-a"}}`)
	_, err = nodes.Patch(t.Context(), "node-a", types.MergePatchType, patch, metav1.PatchOptions{})
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		nodeName, ok := ni.GetNodeName("uuid-a")
		return ok && nodeName == "node-a"
	}, 30*time.Second, 100*time.Millisecond)
}

func TestHandleNodeUpdate_ProviderIDChanges_UpdatesInstanceMap(t *testing.T) {
	tests := []struct {
		name          string
		mapped        map[string]string
		oldUID        types.UID
		newUID        types.UID
		oldProviderID string
		newProviderID string
		want          map[string]string
	}{
		{
			name:          "lambda provider id set after join is mapped",
			mapped:        map[string]string{},
			newProviderID: "lambda://uuid-a",
			want:          map[string]string{"uuid-a": "node-a"},
		},
		{
			name:          "other provider id set after join is not mapped",
			mapped:        map[string]string{},
			newProviderID: "kind://docker/kind/node-a",
			want:          map[string]string{},
		},
		{
			name:          "unchanged provider id keeps the mapping",
			mapped:        map[string]string{"uuid-a": "node-a"},
			oldProviderID: "lambda://uuid-a",
			newProviderID: "lambda://uuid-a",
			want:          map[string]string{"uuid-a": "node-a"},
		},
		{
			name:          "node replaced under the same name moves the mapping",
			mapped:        map[string]string{"uuid-a": "node-a"},
			oldUID:        "uid-1",
			newUID:        "uid-2",
			oldProviderID: "lambda://uuid-a",
			newProviderID: "lambda://uuid-b",
			want:          map[string]string{"uuid-b": "node-a"},
		},
		{
			name:          "node replaced before its provider id is set drops the old mapping",
			mapped:        map[string]string{"uuid-a": "node-a"},
			oldUID:        "uid-1",
			newUID:        "uid-2",
			oldProviderID: "lambda://uuid-a",
			want:          map[string]string{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			oldNode := nodeWithProviderID("node-a", tt.oldProviderID)
			newNode := nodeWithProviderID("node-a", tt.newProviderID)
			oldNode.UID = tt.oldUID
			newNode.UID = tt.newUID
			ni := newInformerForTest(tt.mapped)

			ni.handleNodeUpdate(oldNode, newNode)

			assert.Equal(t, tt.want, ni.instanceToNodeName)
		})
	}
}

func nodeWithProviderID(name, providerID string) *v1.Node {
	return &v1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       v1.NodeSpec{ProviderID: providerID},
	}
}
