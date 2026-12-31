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

package helpers

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	coordinationv1 "k8s.io/api/coordination/v1"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/e2e-framework/klient"
	"sigs.k8s.io/e2e-framework/klient/k8s/resources"
	"sigs.k8s.io/e2e-framework/pkg/envconf"

	"github.com/nvidia/nvsentinel/commons/pkg/statemanager"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/annotation"
)

type RemediationTestContextKey int

const (
	FRKeyNodeName RemediationTestContextKey = iota
	FRKeyNamespace
	FRKeyNodeDrainerConfigMapBackup
)

// faultRemediationName is the name of the fault-remediation configmap and deployment.
const faultRemediationName = "fault-remediation"

// faultRemediationLeaseName is the LeaderElectionID in fault-remediation/main.go.
const faultRemediationLeaseName = "controller-leader-elect-fault-remediation"

const (
	RebootNodeCRDGroup   = "janitor.dgxc.nvidia.com"
	RebootNodeCRDVersion = "v1alpha1"
	RebootNodeCRDPlural  = "rebootnodes"
)

type RemediationTestContext struct {
	NodeName      string
	TestNamespace string
}

func SetupFaultRemediationTest(
	ctx context.Context, t *testing.T, c *envconf.Config, testNamespace string,
) (context.Context, *RemediationTestContext) {
	t.Helper()

	client, err := c.NewClient()
	require.NoError(t, err)

	testCtx := &RemediationTestContext{
		TestNamespace: testNamespace,
	}

	t.Log("Cleaning up existing rebootnode CRs")
	err = DeleteAllCRs(ctx, t, client, RebootNodeGVK)
	require.NoError(t, err)

	nodeName := SelectTestNodeFromUnusedPool(ctx, t, client)
	testCtx.NodeName = nodeName
	ctx = context.WithValue(ctx, FRKeyNodeName, nodeName)
	ctx = context.WithValue(ctx, FRKeyNamespace, testNamespace)

	if testNamespace != "" {
		t.Logf("Creating test namespace: %s", testNamespace)
		err = CreateNamespace(ctx, client, testNamespace)
		require.NoError(t, err)
	}

	return ctx, testCtx
}

func TeardownFaultRemediation(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
	t.Helper()

	client, err := c.NewClient()
	require.NoError(t, err)

	nodeNameVal := ctx.Value(FRKeyNodeName)
	if nodeNameVal == nil {
		t.Log("Skipping teardown: nodeName not set (setup likely failed early)")
		return ctx
	}

	nodeName := nodeNameVal.(string)

	testNamespaceVal := ctx.Value(FRKeyNamespace)

	testNamespace := ""
	if testNamespaceVal != nil {
		testNamespace = testNamespaceVal.(string)
	}

	t.Logf("Cleaning up node %s", nodeName)
	SendHealthyEvent(ctx, t, nodeName)

	err = retry.RetryOnConflict(ConflictBackoff, func() error {
		node, getErr := GetNodeByName(ctx, client, nodeName)
		if getErr != nil {
			return getErr
		}

		if cleanNodeMetadata(node) {
			return client.Resources().Update(ctx, node)
		}

		return nil
	})
	require.NoError(t, err)

	if testNamespace != "" {
		t.Logf("Cleaning up test namespace: %s", testNamespace)

		if err := DeleteNamespace(ctx, t, client, testNamespace); err != nil {
			t.Logf("Failed to delete test namespace %s: %v", testNamespace, err)
		}
	}

	t.Log("Cleaning up rebootnode CRs")

	err = DeleteAllCRs(ctx, t, client, RebootNodeGVK)
	if err != nil {
		t.Logf("Warning: Failed to cleanup rebootnode CRs: %v", err)
	}

	return ctx
}

func cleanNodeMetadata(node *v1.Node) bool {
	modified := false

	if node.Labels != nil {
		if _, exists := node.Labels[statemanager.NVSentinelStateLabelKey]; exists {
			delete(node.Labels, statemanager.NVSentinelStateLabelKey)

			modified = true
		}
	}

	if node.Annotations != nil {
		if _, exists := node.Annotations[annotation.AnnotationKey]; exists {
			delete(node.Annotations, annotation.AnnotationKey)

			modified = true
		}
	}

	return modified
}

// GetRebootNodeCRsForNode returns RebootNode CR names for a node.
// It returns only CRs that have a completionTime.
func GetRebootNodeCRsForNode(ctx context.Context, client klient.Client, nodeName string) ([]string, error) {
	return rebootNodeNamesForNode(ctx, client, nodeName, true)
}

// ListRebootNodeCRsForNode returns every RebootNode CR name for a node.
// A CR that has not completed is included.
func ListRebootNodeCRsForNode(ctx context.Context, client klient.Client, nodeName string) ([]string, error) {
	return rebootNodeNamesForNode(ctx, client, nodeName, false)
}

func rebootNodeNamesForNode(
	ctx context.Context, client klient.Client, nodeName string, completedOnly bool,
) ([]string, error) {
	crs, err := ListAllCRs(ctx, client, RebootNodeGVK)
	if err != nil {
		return nil, err
	}

	var crList []string

	for _, cr := range crs.Items {
		spec, found, _ := unstructured.NestedMap(cr.Object, "spec")
		if !found {
			continue
		}

		crNodeName, found, _ := unstructured.NestedString(spec, "nodeName")
		if !found || crNodeName != nodeName {
			continue
		}

		if !completedOnly {
			crList = append(crList, cr.GetName())

			continue
		}

		completionTime, found, _ := unstructured.NestedString(cr.Object, "status", "completionTime")
		if found && completionTime != "" {
			crList = append(crList, cr.GetName())
		}
	}

	return crList, nil
}

// ApplyFaultRemediationRuleSets appends the rule sets in ruleSetsPath to the config.toml of the
// deployed fault-remediation configmap and restarts fault-remediation. The configmap also holds the
// maintenance templates, so the test adds to the deployed config instead of replacing it.
//
// It registers the restore on parent before it changes the configmap, so a failed restart does not
// leave the rule sets for later tests. Pass the test that owns the feature as parent, not a step.
func ApplyFaultRemediationRuleSets(
	ctx context.Context, t, parent *testing.T, c *envconf.Config, ruleSetsPath string,
) {
	t.Helper()

	ruleSets, err := os.ReadFile(ruleSetsPath)
	require.NoError(t, err)

	t.Logf("Appending the rule sets in %s to the fault-remediation config", ruleSetsPath)

	updateFaultRemediationConfig(ctx, t, parent, c, func(config string) (string, error) {
		return config + "\n" + string(ruleSets), nil
	})
}

// EnableFaultRemediationEscalation turns on escalation.enabled in the fault-remediation config and restarts
// fault-remediation. The cleanup of parent restores the config.
func EnableFaultRemediationEscalation(ctx context.Context, t, parent *testing.T, c *envconf.Config) {
	t.Helper()
	t.Log("Turning on escalation in the fault-remediation config")

	updateFaultRemediationConfig(ctx, t, parent, c, func(config string) (string, error) {
		const off, on = "[escalation]\nenabled = false", "[escalation]\nenabled = true"
		if !strings.Contains(config, off) {
			return "", fmt.Errorf("config.toml of %s has no %q", faultRemediationName, off)
		}

		return strings.Replace(config, off, on, 1), nil
	})
}

// updateFaultRemediationConfig changes config.toml of the fault-remediation ConfigMap with change, restarts
// fault-remediation, and waits until the new pod leads. The cleanup of parent restores the ConfigMap and restarts
// fault-remediation again.
func updateFaultRemediationConfig(ctx context.Context, t, parent *testing.T, c *envconf.Config,
	change func(config string) (string, error)) {
	t.Helper()

	client, err := c.NewClient()
	require.NoError(t, err)

	t.Log("Backing up the fault-remediation configmap")

	backupData, err := BackupConfigMap(ctx, client, faultRemediationName, NVSentinelNamespace)
	require.NoError(t, err)

	restoreCtx := context.WithoutCancel(ctx)

	parent.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(restoreCtx, EventuallyWaitTimeout)
		defer cancel()

		parent.Log("Restoring the fault-remediation configmap")

		err := createConfigMapFromBytes(cleanupCtx, client, backupData, faultRemediationName, NVSentinelNamespace)
		if err == nil {
			err = RestartDeployment(cleanupCtx, parent, client, faultRemediationName, NVSentinelNamespace)
		}

		assert.NoError(parent, err, "restore the fault-remediation configmap")
	})

	err = retry.RetryOnConflict(ConflictBackoff, func() error {
		cm := &v1.ConfigMap{}
		if err := client.Resources().Get(ctx, faultRemediationName, NVSentinelNamespace, cm); err != nil {
			return err
		}

		config, ok := cm.Data["config.toml"]
		if !ok {
			return fmt.Errorf("configmap %s has no config.toml", faultRemediationName)
		}

		changed, err := change(config)
		if err != nil {
			return err
		}

		cm.Data["config.toml"] = changed

		return client.Resources().Update(ctx, cm)
	})
	require.NoError(t, err)

	require.NoError(t, RestartDeployment(ctx, t, client, faultRemediationName, NVSentinelNamespace))
	WaitForFaultRemediationLeader(ctx, t, client)
}

// EscalationEnded reports whether fault-remediation ended an escalation ladder of a fault on the node, so the node
// stays with the operator. Kubernetes mode keeps the ladders in the NodeHealth object, and database mode keeps them
// in the latestFaultRemediationState annotation of the Node.
func EscalationEnded(ctx context.Context, t *testing.T, client klient.Client, nodeName string) bool {
	t.Helper()

	if KubernetesModeDeployed(t, client) {
		nodeHealth, err := GetNodeHealth(ctx, client, nodeName)
		if err != nil || nodeHealth.Status.FaultRemediation == nil {
			return false
		}

		for _, e := range nodeHealth.Status.FaultRemediation.Escalations {
			if e.Ended {
				return true
			}
		}

		return false
	}

	node, err := GetNodeByName(ctx, client, nodeName)
	if err != nil {
		return false
	}

	state := annotation.RemediationStateAnnotation{}
	if err := json.Unmarshal([]byte(node.Annotations[annotation.AnnotationKey]), &state); err != nil {
		return false
	}

	for _, e := range state.Escalations {
		if e.Ended {
			return true
		}
	}

	return false
}

// CountCompletedNewRebootNodeCRs returns how many RebootNode CRs of the node, other than existing, have a completion
// time. It returns -1 when the list fails.
func CountCompletedNewRebootNodeCRs(
	ctx context.Context, t *testing.T, client klient.Client, nodeName string, existing []string,
) int {
	t.Helper()

	crs, err := GetRebootNodeCRsForNode(ctx, client, nodeName)
	if err != nil {
		t.Logf("Failed to list RebootNode CRs: %v", err)

		return -1
	}

	return len(NewCRNames(crs, existing))
}

// NewCRNames returns the names in crs that are not in existing.
func NewCRNames(crs, existing []string) []string {
	var added []string

	for _, cr := range crs {
		if !slices.Contains(existing, cr) {
			added = append(added, cr)
		}
	}

	return added
}

// NodeStateLabel returns the NVSentinel state label of the node, or "" when the read fails.
func NodeStateLabel(ctx context.Context, client klient.Client, nodeName string) string {
	node, err := GetNodeByName(ctx, client, nodeName)
	if err != nil {
		return ""
	}

	return node.Labels[statemanager.NVSentinelStateLabelKey]
}

func TriggerFullRemediationFlow(
	ctx context.Context, t *testing.T, client klient.Client, nodeName string, recommendedAction int,
) {
	t.Helper()
	t.Logf("Triggering full remediation flow for node %s", nodeName)

	t.Log("Step 1: Send fatal health event to trigger quarantine")

	fatalEvent := NewHealthEvent(nodeName).
		WithErrorCode("79").
		WithMessage("XID 79 fatal error").
		WithRecommendedAction(recommendedAction)
	SendHealthEvent(ctx, t, fatalEvent)

	t.Log("Step 2: Wait for node to be cordoned (quarantined)")
	require.Eventually(t, func() bool {
		node, err := GetNodeByName(ctx, client, nodeName)
		if err != nil {
			return false
		}

		return node.Spec.Unschedulable
	}, EventuallyWaitTimeout, WaitInterval)
	t.Log("Node cordoned successfully")

	t.Log("Full remediation flow trigger completed")
}

// WaitForFaultRemediationLeader blocks until a current fault-remediation pod holds the leader election lease.
// fault-remediation is ready before it leads and does not release the lease when it stops, so a pod that starts
// after a scale-down or a restart reconciles only after the previous lease expires.
func WaitForFaultRemediationLeader(ctx context.Context, t *testing.T, c klient.Client) {
	t.Helper()

	require.Eventually(t, func() bool {
		lease := &coordinationv1.Lease{}
		if err := c.Resources().Get(ctx, faultRemediationLeaseName, NVSentinelNamespace, lease); err != nil {
			t.Logf("Error getting lease %s: %v", faultRemediationLeaseName, err)
			return false
		}

		if lease.Spec.HolderIdentity == nil {
			return false
		}

		pods := &v1.PodList{}
		if err := c.Resources(NVSentinelNamespace).List(ctx, pods,
			resources.WithLabelSelector("app.kubernetes.io/name="+faultRemediationName)); err != nil {
			t.Logf("Error listing pods: %v", err)
			return false
		}

		for _, pod := range pods.Items {
			// controller-runtime sets the holder identity to the pod hostname, "_" and a UUID.
			if pod.DeletionTimestamp == nil && strings.HasPrefix(*lease.Spec.HolderIdentity, pod.Name+"_") {
				t.Logf("fault-remediation pod %s holds the lease", pod.Name)
				return true
			}
		}

		return false
	}, EventuallyWaitTimeout, WaitInterval, "a fault-remediation pod should hold the leader election lease")
}
