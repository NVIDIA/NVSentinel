//go:build amd64_group
// +build amd64_group

// Copyright (c) 2026, NVIDIA CORPORATION. All rights reserved.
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

package tests

import (
	"context"
	"slices"
	"testing"

	"tests/helpers"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/apimachinery/pkg/util/wait"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"

	"github.com/nvidia/nvsentinel/commons/pkg/statemanager"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
)

const (
	drainStopLabelKey = "e2e.nvsentinel.nvidia.com/drain-stop"
	drainStopRuleSet  = "e2e-drain-stop"
)

// TestNodeDrainerStopRuleSet checks the stop that a fault triggers. fault-quarantine adds the label
// when it quarantines the node, and node-drainer stops the drain on that label. The node stays
// cordoned, keeps its pods, and gets no maintenance CR.
func TestNodeDrainerStopRuleSet(t *testing.T) {
	feature := features.New("TestNodeDrainerStopRuleSet").WithLabel("suite", "node-drainer")

	const namespace = "drain-stop-test"

	var testCtx *helpers.NodeDrainerTestContext

	var podNames []string

	feature.Setup(func(ctx context.Context, setupT *testing.T, c *envconf.Config) context.Context {
		client, err := c.NewClient()
		require.NoError(setupT, err)

		// Register before the node-drainer teardown so that this runs after it. fault-quarantine leaves
		// its label on a node that is uncordoned by hand, as the teardown does.
		labelCtx := context.WithoutCancel(ctx)
		t.Cleanup(func() {
			if testCtx == nil || testCtx.NodeName == "" {
				return
			}

			cleanupCtx, cancel := context.WithTimeout(labelCtx, helpers.EventuallyWaitTimeout)
			defer cancel()

			assert.NoError(t, helpers.SetNodeLabel(cleanupCtx, client, testCtx.NodeName, drainStopLabelKey, ""))
		})

		ctx, testCtx = helpers.SetupNodeDrainerTestWithCleanup(ctx, setupT, t, c, "data/nd-stop-rule-set.yaml", namespace)
		require.NoError(setupT, helpers.SetNodeLabel(ctx, client, testCtx.NodeName, drainStopLabelKey, ""))

		// Register the restore before the swap: a failed fault-quarantine restart must not leave this
		// config for later tests.
		quarantineBackup, err := helpers.BackupConfigMap(ctx, client, "fault-quarantine", helpers.NVSentinelNamespace)
		require.NoError(setupT, err)

		restoreCtx := context.WithValue(context.WithoutCancel(ctx), helpers.CELKeyConfigMapBackup, quarantineBackup)
		t.Cleanup(func() {
			cleanupCtx, cancel := context.WithTimeout(restoreCtx, helpers.EventuallyWaitTimeout)
			defer cancel()

			helpers.RestoreQuarantineConfig(cleanupCtx, t, c)
		})

		ctx = helpers.ApplyQuarantineConfig(ctx, setupT, c, "data/fq-drain-stop-label.yaml")

		podNames = helpers.CreatePodsFromTemplate(
			ctx, setupT, client, "data/busybox-pods.yaml", testCtx.NodeName, namespace)
		helpers.WaitForPodsRunning(ctx, setupT, client, namespace, podNames)

		return ctx
	})

	feature.Assess("a node that fault-quarantine labels is drain-stopped and keeps its pods", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		client, err := c.NewClient()
		require.NoError(t, err)

		node, err := helpers.GetNodeByName(ctx, client, testCtx.NodeName)
		require.NoError(t, err)
		require.NotContains(t, node.Labels, drainStopLabelKey, "fault-quarantine must add the label, not the test")

		existingCRs, err := helpers.ListRebootNodeCRsForNode(ctx, client, testCtx.NodeName)
		require.NoError(t, err)

		message := "stop rule set drain integration test " + string(uuid.NewUUID())
		helpers.SendHealthEvent(ctx, t, helpers.NewHealthEvent(testCtx.NodeName).
			WithErrorCode("79").
			WithRecommendedAction(int(protos.RecommendedAction_RESTART_VM)).
			WithMessage(message))
		helpers.WaitForNodesCordonState(ctx, t, client, []string{testCtx.NodeName}, true)
		helpers.WaitForNodeLabel(ctx, t, client, testCtx.NodeName, drainStopLabelKey, "true")
		helpers.WaitForNodeLabel(ctx, t, client, testCtx.NodeName,
			statemanager.NVSentinelStateLabelKey, string(statemanager.DrainStoppedLabelValue))

		err = wait.PollUntilContextTimeout(ctx, helpers.WaitInterval, helpers.EventuallyWaitTimeout, true,
			func(ctx context.Context) (bool, error) {
				return helpers.HealthEventDrainStopped(ctx, t, client.RESTConfig(), client, testCtx.NodeName, message,
					drainStopRuleSet), nil
			})
		require.NoError(t, err, "the health event must record a stop by "+drainStopRuleSet)

		require.Never(t, func() bool {
			for _, name := range podNames {
				pod := &v1.Pod{}
				if err := client.Resources().Get(ctx, name, namespace, pod); err != nil || pod.DeletionTimestamp != nil {
					return true
				}
			}

			crs, err := helpers.ListRebootNodeCRsForNode(ctx, client, testCtx.NodeName)
			if !assert.NoError(t, err) {
				return true
			}

			for _, cr := range crs {
				if !slices.Contains(existingCRs, cr) {
					return true
				}
			}

			return false
		}, helpers.NeverWaitTimeout, helpers.WaitInterval,
			"a stopped node must keep its pods and must not get a RebootNode CR")

		for _, name := range podNames {
			pod := &v1.Pod{}
			require.NoError(t, client.Resources().Get(ctx, name, namespace, pod))
			require.Equal(t, v1.PodRunning, pod.Status.Phase)
		}

		return ctx
	})

	testEnv.Test(t, feature.Feature())
}
