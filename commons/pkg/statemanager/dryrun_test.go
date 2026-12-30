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

package statemanager

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

// TestDryRunStateManager runs each call once through the state manager and once through its dry-run wrapper, against
// the same API server. The state manager arm is the guard that the call writes outside dry run.
func TestDryRunStateManager(t *testing.T) {
	ctx := context.Background()
	testEnv := &envtest.Environment{}

	restConfig, err := testEnv.Start()
	require.NoError(t, err, "envtest is not available; run make dev-env-setup and export KUBEBUILDER_ASSETS")
	t.Cleanup(func() {
		require.NoError(t, testEnv.Stop())
	})

	clientSet, err := kubernetes.NewForConfig(restConfig)
	require.NoError(t, err)

	tests := []struct {
		name         string
		label        NVSentinelStateLabelValue // "" creates the node without the label
		call         func(context.Context, StateManager, string) (bool, error)
		wantLive     string // "" means no label
		wantDryRun   string
		wantModified bool // the result outside dry run; dry run returns it only for removals
		removal      bool
	}{
		{
			name: "set on a node without the label",
			call: func(ctx context.Context, m StateManager, node string) (bool, error) {
				return m.UpdateNVSentinelStateNodeLabel(ctx, node, QuarantinedLabelValue, false)
			},
			wantLive:     string(QuarantinedLabelValue),
			wantModified: true,
		},
		{
			name:  "set on a labelled node",
			label: QuarantinedLabelValue,
			call: func(ctx context.Context, m StateManager, node string) (bool, error) {
				return m.UpdateNVSentinelStateNodeLabel(ctx, node, DrainSucceededLabelValue, false)
			},
			wantLive:     string(DrainSucceededLabelValue),
			wantDryRun:   string(QuarantinedLabelValue),
			wantModified: true,
		},
		{
			name:  "set if match",
			label: DrainSucceededLabelValue,
			call: func(ctx context.Context, m StateManager, node string) (bool, error) {
				return m.UpdateNVSentinelStateNodeLabelIfMatch(ctx, node, RemediationStoppedLabelValue,
					DrainSucceededLabelValue)
			},
			wantLive:     string(RemediationStoppedLabelValue),
			wantDryRun:   string(DrainSucceededLabelValue),
			wantModified: true,
		},
		{
			name:  "removal",
			label: DrainingLabelValue,
			call: func(ctx context.Context, m StateManager, node string) (bool, error) {
				return m.UpdateNVSentinelStateNodeLabel(ctx, node, DrainingLabelValue, true)
			},
			wantModified: true,
			removal:      true,
		},
		{
			name:  "removal if match",
			label: RemediationSucceededLabelValue,
			call: func(ctx context.Context, m StateManager, node string) (bool, error) {
				return m.RemoveNVSentinelStateNodeLabelIfMatch(ctx, node, RemediationSucceededLabelValue)
			},
			wantModified: true,
			removal:      true,
		},
	}

	for i, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for _, dryRun := range []bool{false, true} {
				mode := "live"
				manager := NewStateManager(clientSet)
				want := tt.wantLive

				if dryRun {
					mode = "dry-run"
					manager = NewDryRunStateManager(manager)
					want = tt.wantDryRun
				}

				nodeName := fmt.Sprintf("dry-run-label-%s-%d", mode, i)
				labels := map[string]string{"test": "true"}

				if tt.label != "" {
					labels[NVSentinelStateLabelKey] = string(tt.label)
				}

				_, err := clientSet.CoreV1().Nodes().Create(ctx, &corev1.Node{
					ObjectMeta: metav1.ObjectMeta{Name: nodeName, Labels: labels},
				}, metav1.CreateOptions{})
				require.NoError(t, err)

				modified, err := tt.call(ctx, manager, nodeName)
				require.NoError(t, err, mode)
				assert.Equal(t, tt.wantModified && (!dryRun || tt.removal), modified, mode)

				node, err := clientSet.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
				require.NoError(t, err)

				got, exists := node.Labels[NVSentinelStateLabelKey]
				if want == "" {
					assert.False(t, exists, "%s: label %q", mode, got)
				} else {
					assert.Equal(t, want, got, mode)
				}
			}
		})
	}
}
