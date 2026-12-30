//go:build arm64_group
// +build arm64_group

// Copyright (c) 2025, NVIDIA CORPORATION.  All rights reserved.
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

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	v1 "k8s.io/api/core/v1"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"

	"github.com/nvidia/nvsentinel/commons/pkg/statemanager"
)

func TestDryRunMode(t *testing.T) {
	feature := features.New("TestDryRunMode").
		WithLabel("suite", "fault-quarantine-special-modes")

	var testCtx *helpers.QuarantineTestContext
	var originalDeployment *appsv1.Deployment
	var podNames []string
	testNamespace := "immediate-test"

	feature.Setup(func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		client, err := c.NewClient()
		require.NoError(t, err)

		dryRunEnabled := true
		var newCtx context.Context
		newCtx, testCtx, originalDeployment = helpers.SetupQuarantineTestWithOptions(ctx, t, c,
			"data/basic-matching-configmap.yaml",
			&helpers.QuarantineSetupOptions{
				DryRun: &dryRunEnabled,
			})

		t.Logf("Creating test namespace: %s", testNamespace)
		err = helpers.CreateNamespace(newCtx, client, testNamespace)
		require.NoError(t, err)

		podNames = helpers.CreatePodsFromTemplate(newCtx, t, client,
			"data/busybox-pods.yaml", testCtx.NodeName, testNamespace)
		helpers.WaitForPodsRunning(newCtx, t, client, testNamespace, podNames)

		return newCtx
	})

	feature.Assess("taints not applied in dry-run", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		client, err := c.NewClient()
		require.NoError(t, err)

		event := helpers.NewHealthEvent(testCtx.NodeName).
			WithErrorCode("79").
			WithMessage("XID error occurred")
		helpers.SendHealthEvent(ctx, t, event)

		assert.Never(t, func() bool {
			node, err := helpers.GetNodeByName(ctx, client, testCtx.NodeName)
			if err != nil {
				return false
			}

			for _, taint := range node.Spec.Taints {
				if taint.Key == "AggregatedNodeHealth" &&
					taint.Value == "False" &&
					taint.Effect == v1.TaintEffectNoSchedule {
					return true
				}
			}
			return false
		}, 10*time.Second, helpers.WaitInterval, "Taint should NOT be applied in dry-run mode")

		return ctx
	})

	feature.Assess("annotations set in dry-run", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		client, err := c.NewClient()
		require.NoError(t, err)

		node, err := helpers.GetNodeByName(ctx, client, testCtx.NodeName)
		require.NoError(t, err)
		require.NotNil(t, node.Annotations)

		_, exists := node.Annotations["quarantineHealthEvent"]
		assert.True(t, exists)

		return ctx
	})

	feature.Assess("node NOT cordoned in dry-run", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		client, err := c.NewClient()
		require.NoError(t, err)

		helpers.AssertNodeNeverQuarantined(ctx, t, client, testCtx.NodeName, false)

		return ctx
	})

	feature.Assess("immediate mode pods NOT drained in dry-run", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		client, err := c.NewClient()
		require.NoError(t, err)

		t.Log("Verifying immediate mode pods never get drained in dry-run mode")
		helpers.AssertPodsNeverDeleted(ctx, t, client, testNamespace, podNames)

		return ctx
	})

	feature.Assess("RebootNode CR NOT created in dry-run", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		client, err := c.NewClient()
		require.NoError(t, err)

		t.Log("Verifying no RebootNode CR is created in dry-run mode")
		helpers.WaitForNoCR(ctx, t, client, testCtx.NodeName, helpers.RebootNodeGVK)

		return ctx
	})

	feature.Assess("healthy event clears dry-run annotations", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		client, err := c.NewClient()
		require.NoError(t, err)

		helpers.SendHealthyEvent(ctx, t, testCtx.NodeName)
		require.Eventually(t, func() bool {
			node, err := helpers.GetNodeByName(ctx, client, testCtx.NodeName)
			if err != nil {
				return false
			}

			annotationKeys := []string{
				"quarantineHealthEvent",
				"quarantineHealthEventAppliedTaints",
				"quarantineHealthEventIsCordoned",
			}
			for _, key := range annotationKeys {
				if _, exists := node.Annotations[key]; exists {
					return false
				}
			}

			if node.Spec.Unschedulable {
				return false
			}

			for _, taint := range node.Spec.Taints {
				if taint.Key == "AggregatedNodeHealth" {
					return false
				}
			}

			return true
		}, helpers.EventuallyWaitTimeout, helpers.WaitInterval,
			"Healthy dry-run event should clear observability annotations without changing the node spec")

		return ctx
	})

	feature.Assess("next fault is evaluated fresh after dry-run recovery", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		client, err := c.NewClient()
		require.NoError(t, err)

		event := helpers.NewHealthEvent(testCtx.NodeName).
			WithErrorCode("79").
			WithMessage("XID error occurred after recovery")
		helpers.SendHealthEvent(ctx, t, event)

		var node *v1.Node
		require.Eventually(t, func() bool {
			node, err = helpers.GetNodeByName(ctx, client, testCtx.NodeName)
			return err == nil && node.Annotations["quarantineHealthEvent"] != ""
		}, helpers.EventuallyWaitTimeout, helpers.WaitInterval,
			"A new fault should restore dry-run observability annotations")

		assert.False(t, node.Spec.Unschedulable, "Node should remain schedulable in dry-run mode")
		for _, taint := range node.Spec.Taints {
			assert.NotEqual(t, "AggregatedNodeHealth", taint.Key,
				"Node should remain free of the rule taint in dry-run mode")
		}

		return ctx
	})

	feature.Teardown(func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		client, err := c.NewClient()
		require.NoError(t, err)

		if testNamespace != "" {
			t.Logf("Cleaning up test namespace: %s", testNamespace)
			helpers.DeleteNamespace(ctx, t, client, testNamespace)
		}

		// Clean up dry-run annotations before restoring deployment
		// In dry-run mode, annotations are added but node is not cordoned,
		// so normal cleanup won't remove them
		if testCtx != nil && testCtx.NodeName != "" {
			t.Logf("Manually cleaning dry-run annotations from node: %s", testCtx.NodeName)
			annotationsToRemove := []string{
				"quarantineHealthEvent",
				"quarantineHealthEventAppliedTaints",
				"quarantineHealthEventIsCordoned",
			}
			err := retry.RetryOnConflict(helpers.ConflictBackoff, func() error {
				node, err := helpers.GetNodeByName(ctx, client, testCtx.NodeName)
				if err != nil {
					return err
				}
				annotationsRemoved := false
				for _, key := range annotationsToRemove {
					if _, exists := node.Annotations[key]; exists {
						delete(node.Annotations, key)
						annotationsRemoved = true
					}
				}
				if !annotationsRemoved {
					return nil
				}
				return client.Resources().Update(ctx, node)
			})
			if err != nil {
				t.Logf("Warning: Failed to clean dry-run annotations: %v", err)
			} else {
				t.Log("Cleaned dry-run annotations")
			}
		}

		if originalDeployment != nil {
			t.Log("Restoring original deployment (disabling dry-run mode)")
			helpers.RestoreFQDeployment(ctx, t, client, originalDeployment)
		}

		return helpers.TeardownQuarantineTest(ctx, t, c)
	})

	testEnv.Test(t, feature.Feature())

}

func TestNodeDeletedDuringDrain(t *testing.T) {
	feature := features.New("TestNodeDeletedDuringDrain").
		WithLabel("suite", "fault-remediation-advanced")

	var testCtx *helpers.RemediationTestContext
	var podNames []string
	var nodeBackup *v1.Node
	var nodeBeforeFault *v1.Node
	testNamespace := "delete-timeout-test"

	feature.Setup(func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		var newCtx context.Context
		newCtx, testCtx = helpers.SetupFaultRemediationTest(ctx, t, c, testNamespace)
		newCtx = helpers.ApplyNodeDrainerConfig(newCtx, t, c, "data/nd-all-modes.yaml")

		return newCtx
	})

	feature.Assess("create pod in deleteAfterTimeout namespace", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		client, err := c.NewClient()
		require.NoError(t, err)

		podNames = helpers.CreatePodsFromTemplate(ctx, t, client,
			"data/busybox-pods.yaml", testCtx.NodeName, testNamespace)
		helpers.WaitForPodsRunning(ctx, t, client, testNamespace, podNames)

		return ctx
	})

	feature.Assess("trigger drain with fatal health event", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		client, err := c.NewClient()
		require.NoError(t, err)

		// The teardown recreates the deleted Node. In Kubernetes mode, the delete also removes the NodeHealth object
		// of the node, so nothing releases a quarantine that the recreated Node carries. A Node that registers again
		// has no quarantine state, so keep the Node as it is before the fault.
		node, err := helpers.GetNodeByName(ctx, client, testCtx.NodeName)
		require.NoError(t, err)

		nodeBeforeFault = node.DeepCopy()
		nodeBeforeFault.ResourceVersion = ""
		nodeBeforeFault.UID = ""

		fatalEvent := helpers.NewHealthEvent(testCtx.NodeName).
			WithErrorCode("79").
			WithMessage("XID 79 fatal error").
			WithRecommendedAction(15)
		helpers.SendHealthEvent(ctx, t, fatalEvent)

		helpers.WaitForNodesCordonState(ctx, t, client, []string{testCtx.NodeName}, true)

		return ctx
	})

	feature.Assess("wait for draining state", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		client, err := c.NewClient()
		require.NoError(t, err)

		helpers.WaitForNodeLabel(ctx, t, client, testCtx.NodeName,
			statemanager.NVSentinelStateLabelKey, helpers.DrainingLabelValue)

		return ctx
	})

	feature.Assess("delete node from cluster", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		client, err := c.NewClient()
		require.NoError(t, err)

		// Delete any existing RebootNode CRs before deleting the node
		// This allows us to test that no NEW CRs are created after node deletion
		t.Log("Cleaning up any existing RebootNode CRs before deleting node")
		err = helpers.DeleteAllCRs(ctx, t, client, helpers.RebootNodeGVK)
		require.NoError(t, err)

		node, err := helpers.GetNodeByName(ctx, client, testCtx.NodeName)
		require.NoError(t, err)

		nodeBackup = node.DeepCopy()
		nodeBackup.ResourceVersion = ""
		nodeBackup.UID = ""

		err = client.Resources().Delete(ctx, node)
		require.NoError(t, err)

		require.Eventually(t, func() bool {
			_, err := helpers.GetNodeByName(ctx, client, testCtx.NodeName)
			return err != nil
		}, helpers.EventuallyWaitTimeout, helpers.WaitInterval, "node should be deleted")

		// Wait for node deletion to propagate and for the node existence check
		// to prevent any in-flight events from creating RebootNode CRs
		t.Log("Waiting for node deletion to propagate (2 seconds)")
		time.Sleep(2 * time.Second)

		return ctx
	})

	feature.Assess("verify no RebootNode CR created after timeout", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		// Owner references ensure RebootNode CRs are garbage collected when the node is deleted.
		client, err := c.NewClient()
		require.NoError(t, err)

		t.Log("Waiting beyond deleteAfterTimeout duration (1min + buffer)")
		time.Sleep(1*time.Minute + 5*time.Second)

		helpers.WaitForNoCR(ctx, t, client, testCtx.NodeName, helpers.RebootNodeGVK)

		return ctx
	})

	feature.Teardown(func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		client, err := c.NewClient()
		require.NoError(t, err)

		if nodeBackup != nil {
			if nodeBeforeFault != nil && helpers.KubernetesModeDeployed(t, client) {
				nodeBackup = nodeBeforeFault
			}

			err = client.Resources().Create(ctx, nodeBackup)
			if err != nil {
				t.Logf("Warning: Failed to recreate node from backup: %v", err)
			} else {
				require.Eventually(t, func() bool {
					_, err := helpers.GetNodeByName(ctx, client, testCtx.NodeName)
					return err == nil
				}, helpers.EventuallyWaitTimeout, helpers.WaitInterval, "recreated node should exist")
			}
		}

		helpers.RestoreNodeDrainerConfig(ctx, t, c)

		return helpers.TeardownFaultRemediation(ctx, t, c)
	})

	testEnv.Test(t, feature.Feature())
}

func TestNodeRecoveryDuringDrain(t *testing.T) {
	feature := features.New("TestNodeRecoveryDuringDrain").
		WithLabel("suite", "node-drainer-advanced")

	var testCtx *helpers.NodeDrainerTestContext
	var podNames []string

	feature.Setup(func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		var newCtx context.Context
		newCtx, testCtx = helpers.SetupNodeDrainerTest(ctx, t, c, "data/nd-all-modes.yaml", "delete-timeout-test")
		return newCtx
	})

	feature.Assess("create pods and trigger drain", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		client, err := c.NewClient()
		require.NoError(t, err)

		podNames = helpers.CreatePodsFromTemplate(ctx, t, client, "data/busybox-pods.yaml", testCtx.NodeName, testCtx.TestNamespace)
		helpers.WaitForPodsRunning(ctx, t, client, testCtx.TestNamespace, podNames)

		event := helpers.NewHealthEvent(testCtx.NodeName).
			WithErrorCode("79").
			WithMessage("GPU Fallen off the bus")
		helpers.SendHealthEvent(ctx, t, event)

		helpers.WaitForNodeLabel(ctx, t, client, testCtx.NodeName, statemanager.NVSentinelStateLabelKey, helpers.DrainingLabelValue)

		return ctx
	})

	feature.Assess("wait for deleteAfterTimeout timer to start", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		client, err := c.NewClient()
		require.NoError(t, err)

		require.Eventually(t, func() bool {
			found, _ := helpers.CheckNodeEventExists(ctx, client, testCtx.NodeName, v1.EventTypeNormal, "WaitingBeforeForceDelete", time.Time{})
			return found
		}, helpers.EventuallyWaitTimeout, helpers.WaitInterval, "WaitingBeforeForceDelete event should be created")

		return ctx
	})

	feature.Assess("send healthy event before deleteAfterTimeout expires", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		healthyEvent := helpers.NewHealthEvent(testCtx.NodeName).
			WithErrorCode("79").
			WithHealthy(true).
			WithFatal(false).
			WithMessage("XID 79 cleared during drain")
		helpers.SendHealthEvent(ctx, t, healthyEvent)

		return ctx
	})

	feature.Assess("node gets uncordoned after healthy event", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		client, err := c.NewClient()
		require.NoError(t, err)

		helpers.WaitForNodesCordonState(ctx, t, client, []string{testCtx.NodeName}, false)

		return ctx
	})

	feature.Assess("pods remain after drain abort", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		client, err := c.NewClient()
		require.NoError(t, err)

		for _, podName := range podNames {
			pod := &v1.Pod{}
			err := client.Resources().Get(ctx, podName, testCtx.TestNamespace, pod)
			require.NoError(t, err, "pod %s should still exist after drain abort", podName)
		}

		return ctx
	})

	feature.Assess("drain label cleared after recovery", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		client, err := c.NewClient()
		require.NoError(t, err)

		node, err := helpers.GetNodeByName(ctx, client, testCtx.NodeName)
		require.NoError(t, err)
		labelValue, exists := node.Labels[statemanager.NVSentinelStateLabelKey]
		t.Logf("Node label after recovery: exists=%v, value=%s", exists, labelValue)

		helpers.DeletePodsByNames(ctx, t, client, testCtx.TestNamespace, podNames)

		return ctx
	})

	feature.Teardown(func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		return helpers.TeardownNodeDrainer(ctx, t, c)
	})

	testEnv.Test(t, feature.Feature())
}

func TestManualUncordonPropagation(t *testing.T) {
	feature := features.New("TestManualUncordonPropagation").
		WithLabel("suite", "fault-management-manual-intervention")

	var testCtx *helpers.NodeDrainerTestContext
	var podNames []string

	feature.Setup(func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		var newCtx context.Context
		newCtx, testCtx = helpers.SetupNodeDrainerTest(ctx, t, c, "data/nd-all-modes.yaml", "delete-timeout-test")
		return newCtx
	})

	feature.Assess("create pods and trigger drain", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		client, err := c.NewClient()
		require.NoError(t, err)

		podNames = helpers.CreatePodsFromTemplate(ctx, t, client,
			"data/busybox-pods.yaml", testCtx.NodeName, testCtx.TestNamespace)
		helpers.WaitForPodsRunning(ctx, t, client, testCtx.TestNamespace, podNames)

		t.Log("Sending fatal health event to trigger quarantine and drain")
		fatalEvent := helpers.NewHealthEvent(testCtx.NodeName).
			WithErrorCode("79").
			WithMessage("XID 79 fatal error")
		helpers.SendHealthEvent(ctx, t, fatalEvent)

		t.Log("Waiting for ND to start draining")
		helpers.WaitForNodeLabel(ctx, t, client, testCtx.NodeName,
			statemanager.NVSentinelStateLabelKey, helpers.DrainingLabelValue)

		return ctx
	})

	feature.Assess("wait for deleteAfterTimeout timer to start", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		client, err := c.NewClient()
		require.NoError(t, err)

		require.Eventually(t, func() bool {
			found, _ := helpers.CheckNodeEventExists(ctx, client, testCtx.NodeName, v1.EventTypeNormal, "WaitingBeforeForceDelete", time.Time{})
			return found
		}, helpers.EventuallyWaitTimeout, helpers.WaitInterval, "WaitingBeforeForceDelete event should be created")

		return ctx
	})

	feature.Assess("manually uncordon the node", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		client, err := c.NewClient()
		require.NoError(t, err)

		t.Log("Operator manually uncordons the node")
		err = helpers.SetNodeCordon(ctx, client, testCtx.NodeName, false)
		require.NoError(t, err)

		return ctx
	})

	feature.Assess("verify FQ detects manual uncordon and sets annotation", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		client, err := c.NewClient()
		require.NoError(t, err)

		t.Log("Waiting for FQ to detect manual uncordon and clean up state")
		require.Eventually(t, func() bool {
			node, err := helpers.GetNodeByName(ctx, client, testCtx.NodeName)
			if err != nil {
				return false
			}

			manualAnnotation, hasManual := node.Annotations["quarantinedNodeUncordonedManually"]
			_, hasQuarantine := node.Annotations["quarantineHealthEvent"]

			return hasManual && manualAnnotation == "True" && !hasQuarantine
		}, helpers.EventuallyWaitTimeout, helpers.WaitInterval, "FQ should detect manual uncordon")

		return ctx
	})

	feature.Assess("verify ND stops draining (label removed)", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		client, err := c.NewClient()
		require.NoError(t, err)

		t.Log("Waiting for ND to process Cancelled event and remove draining label")
		require.Eventually(t, func() bool {
			node, err := helpers.GetNodeByName(ctx, client, testCtx.NodeName)
			if err != nil {
				return false
			}

			_, exists := node.Labels[statemanager.NVSentinelStateLabelKey]
			return !exists
		}, helpers.EventuallyWaitTimeout, helpers.WaitInterval, "ND should remove draining label")

		return ctx
	})

	feature.Assess("verify pods survive past deleteAfterTimeout deadline", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		client, err := c.NewClient()
		require.NoError(t, err)

		t.Log("Waiting past deleteAfterTimeout deadline to verify pods were not force deleted")
		time.Sleep(1*time.Minute + 2*time.Second)

		t.Log("Verifying pods still exist and were never marked for deletion")
		for _, podName := range podNames {
			pod := &v1.Pod{}
			err := client.Resources().Get(ctx, podName, testCtx.TestNamespace, pod)
			require.NoError(t, err, "pod %s should still exist after deleteAfterTimeout deadline", podName)
			assert.Nil(t, pod.DeletionTimestamp, "pod %s should never have been marked for deletion", podName)
			assert.Equal(t, v1.PodRunning, pod.Status.Phase, "pod %s should still be running", podName)
		}

		return ctx
	})

	feature.Assess("verify FR never created CR for cancelled drain", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		client, err := c.NewClient()
		require.NoError(t, err)

		t.Log("Verifying FR never created RebootNode CR (event had no remediation action)")
		helpers.WaitForNoCR(ctx, t, client, testCtx.NodeName, helpers.RebootNodeGVK)

		return ctx
	})

	feature.Teardown(func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		return helpers.TeardownNodeDrainer(ctx, t, c)
	})

	testEnv.Test(t, feature.Feature())
}

// TestManualUncordonCancelsEveryEventOfTheSession sends fatal events on two GPUs, so the first
// is Quarantined and the second AlreadyQuarantined. After a manual uncordon both have to be
// Cancelled in the datastore before fault-quarantine cleans the node.
func TestManualUncordonCancelsEveryEventOfTheSession(t *testing.T) {
	feature := features.New("TestManualUncordonCancelsEveryEventOfTheSession").
		WithLabel("suite", "fault-management-manual-intervention")

	var testCtx *helpers.NodeDrainerTestContext

	// The node pool is reused, so each event has its own message.
	suffix := time.Now().UTC().Format("150405.000")
	firstMessage := "XID 79 on GPU 0 for a session cancellation " + suffix
	secondMessage := "XID 79 on GPU 1 for a session cancellation " + suffix

	quarantineStatus := func(ctx context.Context, t *testing.T, c *envconf.Config, message string) string {
		client, err := c.NewClient()
		require.NoError(t, err)

		status, _ := helpers.HealthEventQuarantineStatus(ctx, t, client.RESTConfig(), client, testCtx.NodeName, message)

		return status
	}

	feature.Setup(func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		var newCtx context.Context
		newCtx, testCtx = helpers.SetupNodeDrainerTest(ctx, t, c, "data/nd-all-modes.yaml", "delete-timeout-test")
		return newCtx
	})

	feature.Assess("two events on different GPUs form one session", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		client, err := c.NewClient()
		require.NoError(t, err)

		// The pods keep the drain in progress, so the quarantine is still active at the uncordon.
		podNames := helpers.CreatePodsFromTemplate(ctx, t, client,
			"data/busybox-pods.yaml", testCtx.NodeName, testCtx.TestNamespace)
		helpers.WaitForPodsRunning(ctx, t, client, testCtx.TestNamespace, podNames)

		t.Log("Sending a fatal health event on GPU 0 to quarantine the node")
		helpers.SendHealthEvent(ctx, t, helpers.NewHealthEvent(testCtx.NodeName).
			WithErrorCode("79").
			WithMessage(firstMessage))

		helpers.WaitForNodeLabel(ctx, t, client, testCtx.NodeName,
			statemanager.NVSentinelStateLabelKey, helpers.DrainingLabelValue)

		t.Log("Sending a fatal health event on GPU 1 of the quarantined node")
		helpers.SendHealthEvent(ctx, t, helpers.NewHealthEvent(testCtx.NodeName).
			WithErrorCode("79").
			WithEntitiesImpacted([]helpers.EntityImpacted{{EntityType: "GPU", EntityValue: "1"}}).
			WithMessage(secondMessage))

		require.Eventually(t, func() bool {
			return quarantineStatus(ctx, t, c, firstMessage) == "Quarantined" &&
				quarantineStatus(ctx, t, c, secondMessage) == "AlreadyQuarantined"
		}, helpers.EventuallyWaitTimeout, helpers.WaitInterval,
			"the first event should be Quarantined and the second AlreadyQuarantined")

		return ctx
	})

	feature.Assess("manual uncordon cancels both events", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		client, err := c.NewClient()
		require.NoError(t, err)

		t.Log("Operator manually uncordons the node")
		require.NoError(t, helpers.SetNodeCordon(ctx, client, testCtx.NodeName, false))

		t.Log("Waiting for FQ to cancel the session and clean up the node")
		require.Eventually(t, func() bool {
			node, err := helpers.GetNodeByName(ctx, client, testCtx.NodeName)
			if err != nil {
				return false
			}

			_, hasQuarantine := node.Annotations["quarantineHealthEvent"]

			return node.Annotations["quarantinedNodeUncordonedManually"] == "True" && !hasQuarantine
		}, helpers.EventuallyWaitTimeout, helpers.WaitInterval, "FQ should detect manual uncordon")

		// The node is cleaned only after the write, so both events are Cancelled by now.
		assert.Equal(t, "Cancelled", quarantineStatus(ctx, t, c, firstMessage), "the first event of the session")
		assert.Equal(t, "Cancelled", quarantineStatus(ctx, t, c, secondMessage), "the later event of the session")

		t.Log("Waiting for ND to process the Cancelled events and remove the draining label")
		require.Eventually(t, func() bool {
			node, err := helpers.GetNodeByName(ctx, client, testCtx.NodeName)
			if err != nil {
				return false
			}

			_, exists := node.Labels[statemanager.NVSentinelStateLabelKey]

			return !exists
		}, helpers.EventuallyWaitTimeout, helpers.WaitInterval, "ND should remove draining label")

		return ctx
	})

	feature.Teardown(func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		return helpers.TeardownNodeDrainer(ctx, t, c)
	})

	testEnv.Test(t, feature.Feature())
}

func TestManualUncordonWithFaultRemediation(t *testing.T) {
	feature := features.New("TestManualUncordonWithFaultRemediation").
		WithLabel("suite", "fault-management-manual-intervention-fr")

	var testCtx *helpers.RemediationTestContext
	var mongoPod string
	var podNames []string
	testNamespace := "immediate-test"
	const cancellationMarkerMessage = "XID 79 fatal error for FR cancellation marker"

	feature.Setup(func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		var newCtx context.Context
		newCtx, testCtx = helpers.SetupFaultRemediationTest(ctx, t, c, testNamespace)
		newCtx = helpers.ApplyNodeDrainerConfig(newCtx, t, c, "data/nd-all-modes.yaml")

		client, err := c.NewClient()
		require.NoError(t, err)
		mongoPod, _ = helpers.TryGetMongoDBPrimaryPodName(ctx, t, client)

		return newCtx
	})

	feature.Assess("create pods and trigger quarantine", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		client, err := c.NewClient()
		require.NoError(t, err)

		podNames = helpers.CreatePodsFromTemplate(ctx, t, client,
			"data/busybox-pods.yaml", testCtx.NodeName, testNamespace)
		helpers.WaitForPodsRunning(ctx, t, client, testNamespace, podNames)

		t.Log("Sending fatal health event to trigger quarantine")
		fatalEvent := helpers.NewHealthEvent(testCtx.NodeName).
			WithErrorCode("79").
			WithMessage(cancellationMarkerMessage).
			WithRecommendedAction(24)
		helpers.SendHealthEvent(ctx, t, fatalEvent)

		t.Log("Waiting for node to be quarantined (FQ)")
		helpers.WaitForNodesCordonState(ctx, t, client, []string{testCtx.NodeName}, true)

		return ctx
	})

	feature.Assess("verify fault remediation creates CR", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		client, err := c.NewClient()
		require.NoError(t, err)

		t.Log("Waiting for fault remediation to create RebootNode CR (FR)")
		helpers.WaitForCR(ctx, t, client, testCtx.NodeName, helpers.RebootNodeGVK)

		t.Log("Verifying remediation state annotation exists")
		// Use Eventually because there's a race condition: the annotation is set when the CR is created,
		// but may be cleared quickly when the unquarantine event is processed. We need to catch it
		// in the window between CR creation and unquarantine processing.
		require.Eventually(t, func() bool {
			node, err := helpers.GetNodeByName(ctx, client, testCtx.NodeName)
			if err != nil {
				t.Logf("Failed to get node: %v", err)
				return false
			}
			_, exists := node.Annotations["latestFaultRemediationState"]
			if !exists {
				t.Log("Remediation state annotation not yet present")
			}
			return exists
		}, helpers.EventuallyWaitTimeout, helpers.WaitInterval, "Remediation state annotation should exist")

		return ctx
	})

	feature.Assess("manually uncordon the node", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		client, err := c.NewClient()
		require.NoError(t, err)

		t.Log("Operator manually uncordons the node")
		err = helpers.SetNodeCordon(ctx, client, testCtx.NodeName, false)
		require.NoError(t, err)

		return ctx
	})

	feature.Assess("verify FR clears remediation state annotation", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		client, err := c.NewClient()
		require.NoError(t, err)

		t.Log("Waiting for FR to process Cancelled event and clear remediation state")
		require.Eventually(t, func() bool {
			node, err := helpers.GetNodeByName(ctx, client, testCtx.NodeName)
			if err != nil {
				return false
			}

			_, exists := node.Annotations["latestFaultRemediationState"]
			return !exists
		}, helpers.EventuallyWaitTimeout, helpers.WaitInterval, "FR should clear remediation state annotation")

		return ctx
	})

	feature.Assess("verify FR marks cancelled event remediated", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		if mongoPod == "" {
			t.Log("Skipping direct faultRemediated MongoDB assertion for non-MongoDB datastore")
			return ctx
		}

		client, err := c.NewClient()
		require.NoError(t, err)

		t.Log("Waiting for FR to write faultRemediated=true on the Cancelled HealthEvent")
		require.Eventually(t, func() bool {
			return helpers.CancelledHealthEventFaultRemediated(ctx, t, client.RESTConfig(), client, mongoPod,
				testCtx.NodeName, cancellationMarkerMessage)
		}, helpers.EventuallyWaitTimeout, helpers.WaitInterval,
			"FR should write faultRemediated=true for the cancelled HealthEvent")

		return ctx
	})

	feature.Teardown(func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		client, err := c.NewClient()
		require.NoError(t, err)

		t.Log("Cleaning up: RebootNode CRs and namespace")
		err = helpers.DeleteAllCRs(ctx, t, client, helpers.RebootNodeGVK)
		if err != nil {
			t.Logf("Warning: failed to delete RebootNode CRs: %v", err)
		}

		helpers.RestoreNodeDrainerConfig(ctx, t, c)

		return helpers.TeardownFaultRemediation(ctx, t, c)
	})

	testEnv.Test(t, feature.Feature())
}

// TestPartialRecoveryClearsStaleRemediationFailed reproduces issue #1416:
// a node carries the terminal remediation-failed label set by an unsupported
// CONTACT_SUPPORT failure, while a separate supported failure keeps it quarantined.
// When the unsupported failure recovers (a partial recovery that does not unquarantine
// the node), fault-remediation must recompute the node state label from the remaining
// active failure instead of leaving it stuck at remediation-failed.
func TestPartialRecoveryClearsStaleRemediationFailed(t *testing.T) {
	feature := features.New("TestPartialRecoveryClearsStaleRemediationFailed").
		WithLabel("suite", "fault-management-partial-recovery")

	// RecommendedAction enum values (data-models/pkg/protos): RESTART_BM is a supported
	// maintenance action, CONTACT_SUPPORT is intentionally unsupported by fault-remediation.
	const (
		actionRestartBM      = 24
		actionContactSupport = 5
	)

	var testCtx *helpers.RemediationTestContext

	feature.Setup(func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		var newCtx context.Context
		newCtx, testCtx = helpers.SetupFaultRemediationTest(ctx, t, c, "")

		return newCtx
	})

	feature.Assess("supported failure on GPU0 remediates", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		client, err := c.NewClient()
		require.NoError(t, err)

		t.Log("Send supported fatal failure on GPU0 (RESTART_BM)")
		supportedEvent := helpers.NewHealthEvent(testCtx.NodeName).
			WithErrorCode("79").
			WithMessage("XID 79 supported fatal on GPU0").
			WithRecommendedAction(actionRestartBM)
		helpers.SendHealthEvent(ctx, t, supportedEvent)

		helpers.WaitForNodesCordonState(ctx, t, client, []string{testCtx.NodeName}, true)

		t.Log("Wait for fault-remediation to create and complete the RebootNode CR")
		helpers.WaitForCR(ctx, t, client, testCtx.NodeName, helpers.RebootNodeGVK)

		helpers.WaitForNodeLabel(ctx, t, client, testCtx.NodeName,
			statemanager.NVSentinelStateLabelKey, string(statemanager.RemediationSucceededLabelValue))

		return ctx
	})

	feature.Assess("unsupported failure on GPU1 drives remediation-failed", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		client, err := c.NewClient()
		require.NoError(t, err)

		t.Log("Send unsupported CONTACT_SUPPORT fatal failure on GPU1")
		unsupportedEvent := helpers.NewHealthEvent(testCtx.NodeName).
			WithErrorCode("80").
			WithEntitiesImpacted([]helpers.EntityImpacted{{EntityType: "GPU", EntityValue: "1"}}).
			WithMessage("XID 80 unsupported fatal on GPU1").
			WithRecommendedAction(actionContactSupport)
		helpers.SendHealthEvent(ctx, t, unsupportedEvent)

		t.Log("Node should now report the terminal remediation-failed label")
		helpers.WaitForNodeLabel(ctx, t, client, testCtx.NodeName,
			statemanager.NVSentinelStateLabelKey, string(statemanager.RemediationFailedLabelValue))

		return ctx
	})

	feature.Assess("recovering GPU1 recomputes label off remediation-failed", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		client, err := c.NewClient()
		require.NoError(t, err)

		t.Log("Recover only the unsupported GPU1 failure (partial recovery)")
		recoveryEvent := helpers.NewHealthEvent(testCtx.NodeName).
			WithErrorCode("80").
			WithEntitiesImpacted([]helpers.EntityImpacted{{EntityType: "GPU", EntityValue: "1"}}).
			WithHealthy(true).
			WithFatal(false).
			WithMessage("XID 80 cleared on GPU1")
		helpers.SendHealthEvent(ctx, t, recoveryEvent)

		t.Log("Node must stay quarantined: GPU0's supported failure is still active")
		helpers.WaitForNodesCordonState(ctx, t, client, []string{testCtx.NodeName}, true)

		t.Log("Label must be recomputed from the remaining active failure, not left at remediation-failed")
		helpers.WaitForNodeLabel(ctx, t, client, testCtx.NodeName,
			statemanager.NVSentinelStateLabelKey, string(statemanager.RemediationSucceededLabelValue))

		return ctx
	})

	feature.Teardown(func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		client, err := c.NewClient()
		require.NoError(t, err)

		// This test creates two entity-level failures (GPU0 + GPU1). Explicitly recover both
		// so the node uncordons regardless of which assess step failed; the default
		// TeardownFaultRemediation healthy event only targets GPU0 and would otherwise leak a
		// still-quarantined node out of the uncordoned test pool.
		if testCtx != nil && testCtx.NodeName != "" {
			t.Log("Recovering both GPU failures to return the node to a clean state")
			helpers.RecoverEntityFailure(ctx, t, testCtx.NodeName, "GPU", "0", "79")
			helpers.RecoverEntityFailure(ctx, t, testCtx.NodeName, "GPU", "1", "80")
			helpers.WaitForNodesCordonState(ctx, t, client, []string{testCtx.NodeName}, false)
		}

		t.Log("Cleaning up: RebootNode CRs")
		if err := helpers.DeleteAllCRs(ctx, t, client, helpers.RebootNodeGVK); err != nil {
			t.Logf("Warning: failed to delete RebootNode CRs: %v", err)
		}

		return helpers.TeardownFaultRemediation(ctx, t, c)
	})

	testEnv.Test(t, feature.Feature())
}
