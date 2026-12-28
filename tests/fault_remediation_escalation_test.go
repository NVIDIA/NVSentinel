//go:build amd64_group
// +build amd64_group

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

package tests

import (
	"context"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/uuid"
	"sigs.k8s.io/e2e-framework/klient"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"

	"github.com/nvidia/nvsentinel/commons/pkg/statemanager"
	"tests/helpers"
)

// TestEscalationLadderClimbsThenHandsOff checks an escalation ladder in a deployed install, in database mode and in
// Kubernetes mode. The ladder is RESTART_VM, RESTART_BM, CONTACT_SUPPORT. The first report runs the first tier. When
// the fault comes back after its maintenance CR finished, the second tier runs. When it comes back again, the ladder
// hands the node to the operator: remediation-failed, and no third maintenance CR. With escalation off, each repeat
// would get another maintenance CR. Database mode counts a repeat that the datastore stored more than 30 seconds after
// the CR finished, and Kubernetes mode counts the repeat that the report-again request lets the connector write. So
// the test sends the fault again until the next step shows.
func TestEscalationLadderClimbsThenHandsOff(t *testing.T) {
	feature := features.New("TestEscalationLadderClimbsThenHandsOff").WithLabel("suite", "fault-remediation")

	var testCtx *helpers.RemediationTestContext

	feature.Setup(func(ctx context.Context, setupT *testing.T, c *envconf.Config) context.Context {
		ctx, testCtx = helpers.SetupFaultRemediationTest(ctx, setupT, c, "")

		helpers.EnableFaultRemediationEscalation(ctx, setupT, t, c)

		return ctx
	})

	feature.Assess("the fault climbs the ladder, then the node stays with the operator", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		client, err := c.NewClient()
		require.NoError(t, err)

		node := testCtx.NodeName
		existing, err := helpers.ListRebootNodeCRsForNode(ctx, client, node)
		require.NoError(t, err)

		fault := helpers.NewHealthEvent(node).
			WithErrorCode("79").
			WithMessage("escalation ladder E2E test "+string(uuid.NewUUID())).
			WithEscalationLadder("RESTART_VM", "RESTART_BM", "CONTACT_SUPPORT")

		helpers.SendHealthEvent(ctx, t, fault)
		helpers.WaitForNodesCordonState(ctx, t, client, []string{node}, true)
		require.Eventually(t, func() bool { return completedCRs(ctx, t, client, node, existing) == 1 },
			helpers.EventuallyWaitTimeout, helpers.WaitInterval, "the first tier gets a maintenance CR that completes")

		helpers.SendHealthEventUntil(t, fault, func() bool { return completedCRs(ctx, t, client, node, existing) == 2 },
			"the fault coming back after the first tier starts the second tier")

		helpers.SendHealthEventUntil(t, fault, func() bool {
			return helpers.EscalationEnded(ctx, t, client, node) &&
				nodeStateLabel(ctx, client, node) == string(statemanager.RemediationFailedLabelValue)
		}, "the fault coming back after the second tier hands the node to the operator")

		helpers.SendHealthEvent(ctx, t, fault)
		require.Never(t, func() bool {
			crs, err := helpers.ListRebootNodeCRsForNode(ctx, client, node)

			return !assert.NoError(t, err) || len(newCRs(crs, existing)) > 2
		}, helpers.NeverWaitTimeout, helpers.WaitInterval, "an ended ladder creates no third maintenance CR")

		require.Equal(t, string(statemanager.RemediationFailedLabelValue), nodeStateLabel(ctx, client, node))

		return ctx
	})

	feature.Teardown(func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		return helpers.TeardownFaultRemediation(ctx, t, c)
	})

	testEnv.Test(t, feature.Feature())
}

// completedCRs returns how many RebootNode CRs of the node, other than existing, have a completion time.
func completedCRs(ctx context.Context, t *testing.T, client klient.Client, node string, existing []string) int {
	t.Helper()

	crs, err := helpers.ListAllCRs(ctx, client, helpers.RebootNodeGVK)
	if err != nil {
		t.Logf("Failed to list RebootNode CRs: %v", err)

		return -1
	}

	count := 0

	for _, cr := range crs.Items {
		nodeName, _, _ := unstructured.NestedString(cr.Object, "spec", "nodeName")
		completion, _, _ := unstructured.NestedString(cr.Object, "status", "completionTime")

		if nodeName == node && completion != "" && !slices.Contains(existing, cr.GetName()) {
			count++
		}
	}

	return count
}

// newCRs returns the names in crs that are not in existing.
func newCRs(crs, existing []string) []string {
	var added []string

	for _, cr := range crs {
		if !slices.Contains(existing, cr) {
			added = append(added, cr)
		}
	}

	return added
}

// nodeStateLabel returns the NVSentinel state label of the node, or "" when the read fails.
func nodeStateLabel(ctx context.Context, client klient.Client, nodeName string) string {
	node, err := helpers.GetNodeByName(ctx, client, nodeName)
	if err != nil {
		return ""
	}

	return node.Labels[statemanager.NVSentinelStateLabelKey]
}
