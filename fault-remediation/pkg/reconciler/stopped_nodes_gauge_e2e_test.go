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

package reconciler

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/metadata"

	"github.com/nvidia/nvsentinel/commons/pkg/statemanager"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/metrics"
)

// remediationStoppedSeries reports whether the gauge has a series for the node.
func remediationStoppedSeries(t *testing.T, nodeName string) bool {
	t.Helper()

	ch := make(chan prometheus.Metric, 64)
	metrics.CurrentRemediationStoppedNodes.Collect(ch)
	close(ch)

	for metric := range ch {
		var out dto.Metric
		require.NoError(t, metric.Write(&out))

		for _, label := range out.GetLabel() {
			if label.GetName() == "node_name" && label.GetValue() == nodeName {
				return true
			}
		}
	}

	return false
}

func setNodeStateLabel(ctx context.Context, t *testing.T, nodeName string, value statemanager.NVSentinelStateLabelValue) {
	t.Helper()

	patch, err := json.Marshal(map[string]any{
		"metadata": map[string]any{"labels": map[string]any{statemanager.NVSentinelStateLabelKey: string(value)}},
	})
	require.NoError(t, err)

	_, err = testClient.CoreV1().Nodes().Patch(ctx, nodeName, types.MergePatchType, patch, metav1.PatchOptions{})
	require.NoError(t, err)
}

// TestRemediationStoppedNodesGauge runs the gauge against the API server, because the selector, not
// the handlers, turns a label change into the delete that removes a series.
func TestRemediationStoppedNodesGauge(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())

	stoppedAtStart := "gauge-stopped-at-start"
	createTestNode(ctx, stoppedAtStart, nil, map[string]string{
		statemanager.NVSentinelStateLabelKey: string(statemanager.RemediationStoppedLabelValue),
	})

	t.Cleanup(func() {
		_ = testClient.CoreV1().Nodes().Delete(context.Background(), stoppedAtStart, metav1.DeleteOptions{})
	})

	stoppedLater := "gauge-stopped-later"
	createTestNode(ctx, stoppedLater, nil, map[string]string{
		statemanager.NVSentinelStateLabelKey: string(statemanager.DrainSucceededLabelValue),
	})
	t.Cleanup(func() {
		_ = testClient.CoreV1().Nodes().Delete(context.Background(), stoppedLater, metav1.DeleteOptions{})
	})

	client, err := metadata.NewForConfig(testRestConfig)
	require.NoError(t, err)

	done := make(chan error, 1)

	go func() {
		done <- metrics.RemediationStoppedNodesGauge(client).Start(ctx)
	}()

	present := func(nodeName string) func() bool {
		return func() bool { return remediationStoppedSeries(t, nodeName) }
	}
	absent := func(nodeName string) func() bool {
		return func() bool { return !remediationStoppedSeries(t, nodeName) }
	}

	// A restart lists the nodes that are already stopped.
	require.Eventually(t, present(stoppedAtStart), 10*time.Second, 50*time.Millisecond)
	assert.False(t, remediationStoppedSeries(t, stoppedLater))

	setNodeStateLabel(ctx, t, stoppedLater, statemanager.RemediationStoppedLabelValue)
	require.Eventually(t, present(stoppedLater), 10*time.Second, 50*time.Millisecond)

	// A later event moves the label on.
	setNodeStateLabel(ctx, t, stoppedLater, statemanager.RemediatingLabelValue)
	require.Eventually(t, absent(stoppedLater), 10*time.Second, 50*time.Millisecond)

	require.NoError(t, testClient.CoreV1().Nodes().Delete(ctx, stoppedAtStart, metav1.DeleteOptions{}))
	require.Eventually(t, absent(stoppedAtStart), 10*time.Second, 50*time.Millisecond)

	setNodeStateLabel(ctx, t, stoppedLater, statemanager.RemediationStoppedLabelValue)
	require.Eventually(t, present(stoppedLater), 10*time.Second, 50*time.Millisecond)

	cancel()
	require.NoError(t, <-done)
	assert.False(t, remediationStoppedSeries(t, stoppedLater), "a stopped runnable reports nothing")
}
