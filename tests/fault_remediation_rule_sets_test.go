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
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/apimachinery/pkg/util/wait"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"

	"github.com/nvidia/nvsentinel/commons/pkg/statemanager"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
)

const (
	remediationStopLabelKey   = "e2e.nvsentinel.nvidia.com/remediation-stop"
	remediationStopRuleSet    = "e2e-remediation-stop"
	remediationActionLabelKey = "e2e.nvsentinel.nvidia.com/remediation-action"
	remediationActionRuleSet  = "e2e-remediation-action"
)

// TestFaultRemediationStopRuleSet checks a stop rule set that matches a node label. The node is
// quarantined and drained as usual. fault-remediation then records the stop, creates no maintenance
// CR, and sets remediation-stopped. The event is closed as not remediated.
func TestFaultRemediationStopRuleSet(t *testing.T) {
	feature := features.New("TestFaultRemediationStopRuleSet").WithLabel("suite", "fault-remediation")

	var testCtx *helpers.RemediationTestContext

	feature.Setup(func(ctx context.Context, setupT *testing.T, c *envconf.Config) context.Context {
		client, err := c.NewClient()
		require.NoError(setupT, err)

		ctx, testCtx = helpers.SetupFaultRemediationTest(ctx, setupT, c, "")

		// Registered on the parent test, so it runs after the feature teardown has released the node.
		labelCtx := context.WithoutCancel(ctx)
		t.Cleanup(func() {
			cleanupCtx, cancel := context.WithTimeout(labelCtx, helpers.EventuallyWaitTimeout)
			defer cancel()

			assert.NoError(t, helpers.SetNodeLabel(cleanupCtx, client, testCtx.NodeName, remediationStopLabelKey, ""))
		})

		helpers.ApplyFaultRemediationRuleSets(ctx, setupT, t, c, "data/fr-stop-rule-set.toml")

		require.NoError(setupT,
			helpers.SetNodeLabel(ctx, client, testCtx.NodeName, remediationStopLabelKey, "true"))

		return ctx
	})

	feature.Assess("a matched node gets no CR and reads remediation-stopped", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		client, err := c.NewClient()
		require.NoError(t, err)

		existingCRs, err := helpers.ListRebootNodeCRsForNode(ctx, client, testCtx.NodeName)
		require.NoError(t, err)

		message := "stop rule set remediation integration test " + string(uuid.NewUUID())
		helpers.SendHealthEvent(ctx, t, helpers.NewHealthEvent(testCtx.NodeName).
			WithErrorCode("79").
			WithRecommendedAction(int(protos.RecommendedAction_RESTART_VM)).
			WithMessage(message))
		helpers.WaitForNodesCordonState(ctx, t, client, []string{testCtx.NodeName}, true)
		helpers.WaitForNodeLabel(ctx, t, client, testCtx.NodeName,
			statemanager.NVSentinelStateLabelKey, string(statemanager.RemediationStoppedLabelValue))

		err = wait.PollUntilContextTimeout(ctx, helpers.WaitInterval, helpers.EventuallyWaitTimeout, true,
			func(ctx context.Context) (bool, error) {
				return helpers.HealthEventRemediationStopped(ctx, t, client.RESTConfig(), client, testCtx.NodeName,
					message, remediationStopRuleSet), nil
			})
		require.NoError(t, err,
			"the health event must record a stop by "+remediationStopRuleSet+" and be closed as not remediated")

		require.Never(t, func() bool {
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
		}, helpers.NeverWaitTimeout, helpers.WaitInterval, "a stopped node must not get a RebootNode CR")

		node, err := helpers.GetNodeByName(ctx, client, testCtx.NodeName)
		require.NoError(t, err)
		require.True(t, node.Spec.Unschedulable, "a stopped node stays cordoned")
		require.Equal(t, string(statemanager.RemediationStoppedLabelValue),
			node.Labels[statemanager.NVSentinelStateLabelKey])

		return ctx
	})

	feature.Teardown(func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		return helpers.TeardownFaultRemediation(ctx, t, c)
	})

	testEnv.Test(t, feature.Feature())
}

// TestFaultRemediationActionRuleSet checks a rule set that selects the action for a matched node. The event recommends
// CONTACT_SUPPORT, which has no entry in the deployed maintenance actions, so without the rule set the node reads
// remediation-failed and gets no CR. The rule set sends it to RESTART_BM: fault-remediation creates a RebootNode CR,
// records the rule set and the action on the event, and closes it as remediated.
func TestFaultRemediationActionRuleSet(t *testing.T) {
	feature := features.New("TestFaultRemediationActionRuleSet").WithLabel("suite", "fault-remediation")

	var testCtx *helpers.RemediationTestContext

	feature.Setup(func(ctx context.Context, setupT *testing.T, c *envconf.Config) context.Context {
		client, err := c.NewClient()
		require.NoError(setupT, err)

		ctx, testCtx = helpers.SetupFaultRemediationTest(ctx, setupT, c, "")

		// Registered on the parent test, so it runs after the feature teardown has released the node.
		labelCtx := context.WithoutCancel(ctx)
		t.Cleanup(func() {
			cleanupCtx, cancel := context.WithTimeout(labelCtx, helpers.EventuallyWaitTimeout)
			defer cancel()

			assert.NoError(t, helpers.SetNodeLabel(cleanupCtx, client, testCtx.NodeName, remediationActionLabelKey, ""))
		})

		helpers.ApplyFaultRemediationRuleSets(ctx, setupT, t, c, "data/fr-action-rule-set.toml")

		require.NoError(setupT,
			helpers.SetNodeLabel(ctx, client, testCtx.NodeName, remediationActionLabelKey, "restart"))

		return ctx
	})

	feature.Assess("a matched node is remediated with the selected action", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		client, err := c.NewClient()
		require.NoError(t, err)

		message := "action rule set remediation integration test " + string(uuid.NewUUID())
		helpers.SendHealthEvent(ctx, t, helpers.NewHealthEvent(testCtx.NodeName).
			WithErrorCode("79").
			WithRecommendedAction(int(protos.RecommendedAction_CONTACT_SUPPORT)).
			WithMessage(message))
		helpers.WaitForNodesCordonState(ctx, t, client, []string{testCtx.NodeName}, true)

		helpers.WaitForCR(ctx, t, client, testCtx.NodeName, helpers.RebootNodeGVK)
		helpers.WaitForNodeLabel(ctx, t, client, testCtx.NodeName,
			statemanager.NVSentinelStateLabelKey, string(statemanager.RemediationSucceededLabelValue))

		err = wait.PollUntilContextTimeout(ctx, helpers.WaitInterval, helpers.EventuallyWaitTimeout, true,
			func(ctx context.Context) (bool, error) {
				return helpers.HealthEventRemediationSelected(ctx, t, client.RESTConfig(), client, testCtx.NodeName,
					message, remediationActionRuleSet, "RESTART_BM"), nil
			})
		require.NoError(t, err,
			"the health event must record RESTART_BM selected by "+remediationActionRuleSet+" and be closed as remediated")

		return ctx
	})

	feature.Teardown(func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		return helpers.TeardownFaultRemediation(ctx, t, c)
	})

	testEnv.Test(t, feature.Feature())
}
