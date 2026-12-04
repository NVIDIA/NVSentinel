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
	"testing"
	"time"

	"tests/helpers"

	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"
)

const (
	customDrainNamespace     = "custom-drain-test"
	customDrainMessagePrefix = "GPU fallen off the bus during custom drain test"
	// customDrainIdleWait covers one read of an unfinished DrainRequest.
	// node-drainer reads that object about every 30 seconds, and the test pod must still be there.
	customDrainIdleWait = 45 * time.Second
)

func TestNodeDrainerCustomDrain(t *testing.T) {
	feature := features.New("TestNodeDrainerCustomDrain").
		WithLabel("suite", "node-drainer")

	var testCtx *helpers.CustomDrainTestContext

	feature.Setup(func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		testCtx = helpers.SetupCustomDrainTest(ctx, t, c, customDrainNamespace, customDrainMessagePrefix)

		return ctx
	})

	feature.Assess("custom drain completes when the DrainRequest is marked done", func(
		ctx context.Context, t *testing.T, c *envconf.Config,
	) context.Context {
		client, err := c.NewClient()
		require.NoError(t, err)

		nodeName, namespace, podName := testCtx.NodeName, testCtx.TestNamespace, testCtx.PodNames[0]

		event := helpers.NewHealthEvent(nodeName).
			WithErrorCode("79").
			WithMessage(testCtx.Message)
		helpers.SendHealthEvent(ctx, t, event)

		drainRequest := helpers.WaitForDrainRequest(ctx, t, client, nodeName)
		helpers.RequireDrainRequestForPod(t, drainRequest, nodeName, namespace, podName)

		t.Log("Checking that the test pod stays while the DrainRequest is unfinished")
		require.Never(t, func() bool {
			return helpers.IsPodDeletedOrTerminating(ctx, client, namespace, podName)
		}, customDrainIdleWait, helpers.WaitInterval, "node-drainer deleted the test pod")

		// AlreadyDrained is final and fault-remediation is scaled to 0, so one check here covers the whole wait.
		_, _, _, drained := helpers.HealthEventDrainScope(
			ctx, t, client.RESTConfig(), client, nodeName, testCtx.Message)
		require.False(t, drained, "the health event reached AlreadyDrained before the DrainRequest was complete")

		helpers.CompleteDrainRequest(ctx, t, client, drainRequest.GetName())

		require.Eventually(t, func() bool {
			_, _, method, ok := helpers.HealthEventDrainScope(
				ctx, t, client.RESTConfig(), client, nodeName, testCtx.Message)

			return ok && method == "Custom"
		}, helpers.EventuallyWaitTimeout, helpers.WaitInterval,
			"health event should reach AlreadyDrained with method Custom")

		helpers.WaitForNoDrainRequest(ctx, t, client, nodeName)

		pod := &v1.Pod{}
		require.NoError(t, client.Resources().Get(ctx, podName, namespace, pod))
		require.Nil(t, pod.DeletionTimestamp, "node-drainer deleted the test pod after the drain completed")

		return ctx
	})

	feature.Teardown(func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		helpers.TeardownCustomDrainTest(ctx, t, c, testCtx)

		return ctx
	})

	testEnv.Test(t, feature.Feature())
}
