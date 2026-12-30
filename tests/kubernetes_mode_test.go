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
	"testing"

	"tests/helpers"

	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"

	"github.com/nvidia/nvsentinel/store-client/api/v1alpha1"
)

const (
	// ttlDeletionsMetric counts the deletes of the TTL controller, by kind.
	ttlDeletionsMetric = "janitor_ttl_deletions_total"
	// openFaultsMetric is the number of open faults of each agent and check in the NodeHealth objects.
	openFaultsMetric = "nvsentinel_nodehealth_open_faults"
)

// TestKubernetesModeIdleObjectIsDeleted follows one fault in Kubernetes mode: the platform connector writes the
// NodeHealth object, fault-quarantine quarantines the node, the TTL controller counts the open fault, a healthy event
// clears the fault, fault-quarantine releases the node, and the TTL controller deletes the idle object. The janitor
// unit tests check each hold that keeps an object.
func TestKubernetesModeIdleObjectIsDeleted(t *testing.T) {
	if !helpers.KubernetesModeDeployed(t, testEnv.EnvConf().Client()) {
		t.Skip("the run did not deploy Kubernetes mode")
	}

	feature := features.New("TestKubernetesModeIdleObjectIsDeleted").
		WithLabel("suite", "kubernetes-mode")

	var (
		testCtx         *helpers.QuarantineTestContext
		deletionsBefore float64
	)

	nodeHealthDeletions := map[string]string{"kind": "NodeHealth"}

	feature.Setup(func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		var newCtx context.Context
		newCtx, testCtx = helpers.SetupQuarantineTest(ctx, t, c, "")

		var err error
		deletionsBefore, err = helpers.ComponentMetric(newCtx, t, c, helpers.TTLControllerName, ttlDeletionsMetric,
			nodeHealthDeletions)
		require.NoError(t, err, "failed to read the metrics of the TTL controller")

		return newCtx
	})

	feature.Assess("the platform connector writes the fault and fault-quarantine quarantines the node",
		func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
			client, err := c.NewClient()
			require.NoError(t, err)

			// The recommended action is NONE, so fault-remediation creates no maintenance CR.
			event := helpers.NewHealthEvent(testCtx.NodeName).WithErrorCode("79")
			helpers.SendHealthEvent(ctx, t, event)

			helpers.AssertQuarantineState(ctx, t, client, testCtx.NodeName, helpers.QuarantineAssertion{
				ExpectCordoned: true,
				AnnotationChecks: []helpers.AnnotationCheck{
					{Key: helpers.QuarantineHealthEventAnnotationKey, ShouldExist: true},
				},
			})

			require.Eventually(t, func() bool {
				nodeHealth, err := helpers.GetNodeHealth(ctx, client, testCtx.NodeName)
				if err != nil {
					t.Logf("No NodeHealth object to read yet: %v", err)

					return false
				}

				quarantine := nodeHealth.Status.FaultQuarantine

				return helpers.NodeHealthHasFault(nodeHealth, event) && quarantine != nil &&
					quarantine.State == v1alpha1.QuarantineStateQuarantined
			}, helpers.EventuallyWaitTimeout, helpers.WaitInterval,
				"the NodeHealth object never had the fault and the quarantine of the node")

			require.Eventually(t, func() bool {
				open, err := helpers.ComponentMetric(ctx, t, c, helpers.TTLControllerName, openFaultsMetric,
					map[string]string{"agent": event.Agent, "check_name": event.CheckName})
				if err != nil {
					t.Logf("Failed to read the metrics of the TTL controller: %v", err)

					return false
				}

				return open >= 1
			}, helpers.EventuallyWaitTimeout, helpers.WaitInterval, "the TTL controller never counted the open fault")

			return ctx
		})

	feature.Assess("the TTL controller deletes the idle object after the release",
		func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
			client, err := c.NewClient()
			require.NoError(t, err)

			helpers.SendHealthyEvent(ctx, t, testCtx.NodeName)
			helpers.WaitForNodesCordonState(ctx, t, client, []string{testCtx.NodeName}, false)

			require.Eventually(t, func() bool {
				_, err := helpers.GetNodeHealth(ctx, client, testCtx.NodeName)

				return apierrors.IsNotFound(err)
			}, helpers.EventuallyWaitTimeout, helpers.WaitInterval,
				"the TTL controller never deleted the idle NodeHealth object")

			// The TTL controller counts a delete after the API server confirms it.
			require.Eventually(t, func() bool {
				deletions, err := helpers.ComponentMetric(ctx, t, c, helpers.TTLControllerName, ttlDeletionsMetric,
					nodeHealthDeletions)
				if err != nil {
					t.Logf("Failed to read the metrics of the TTL controller: %v", err)

					return false
				}

				return deletions > deletionsBefore
			}, helpers.EventuallyWaitTimeout, helpers.WaitInterval, "the TTL controller never counted the delete")

			return ctx
		})

	feature.Teardown(helpers.TeardownQuarantineTest)

	testEnv.Test(t, feature.Feature())
}
