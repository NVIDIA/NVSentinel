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

	pb "github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/stretchr/testify/require"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"
)

const (
	customDrainNamespace     = "custom-drain-test"
	customDrainMessagePrefix = "GPU fallen off the bus during custom drain test"
	// customDrainIdleWait ends after node-drainer's first read of the unfinished DrainRequest and before its
	// second. node-drainer retries with a delay that starts at 10 seconds and doubles, so it reads the
	// DrainRequest about 10 and 30 seconds after it creates it. The reads come later if an earlier pass of the
	// health event failed.
	customDrainIdleWait = 20 * time.Second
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

		// fault-remediation skips an event with action NONE, so it creates no maintenance CR for the test node.
		event := helpers.NewHealthEvent(nodeName).
			WithErrorCode("79").
			WithRecommendedAction(int(pb.RecommendedAction_NONE)).
			WithMessage(testCtx.Message)
		helpers.SendHealthEvent(ctx, t, event)

		drainRequest := helpers.WaitForDrainRequest(ctx, t, client, nodeName)
		helpers.RequireDrainRequestForPod(t, drainRequest, nodeName, namespace, podName, testCtx.Message)

		// node-drainer deletes the DrainRequest when it finishes the drain or when the health event is cancelled.
		// Neither must happen before the test marks the DrainRequest complete.
		t.Log("Checking that node-drainer waits while the DrainRequest is unfinished")
		require.Never(t, func() bool {
			return helpers.IsDrainRequestGone(ctx, client, drainRequest.GetName())
		}, customDrainIdleWait, helpers.WaitInterval,
			"the DrainRequest disappeared before the test marked it complete")

		helpers.CompleteDrainRequest(ctx, t, client, drainRequest.GetName())

		require.Eventually(t, func() bool {
			_, _, method, ok := helpers.HealthEventDrainScope(
				ctx, t, client.RESTConfig(), client, nodeName, testCtx.Message)

			return ok && method == "Custom"
		}, helpers.EventuallyWaitTimeout, helpers.WaitInterval,
			"health event should reach AlreadyDrained with method Custom")

		helpers.WaitForNoDrainRequest(ctx, t, client, nodeName)

		return ctx
	})

	feature.Teardown(func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		helpers.TeardownCustomDrainTest(ctx, t, c, testCtx)

		return ctx
	})

	testEnv.Test(t, feature.Feature())
}
