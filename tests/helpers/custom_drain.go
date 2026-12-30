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

package helpers

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/e2e-framework/klient"
	"sigs.k8s.io/e2e-framework/klient/k8s/resources"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
)

const (
	// CustomDrainNodeLabelKey and CustomDrainNodeLabelValue form the label that node-drainer.customDrain.nodeSelector
	// in values-tilt.yaml matches. Only nodes with this label use custom drain.
	CustomDrainNodeLabelKey   = "e2e.nvsentinel.nvidia.com/custom-drain"
	CustomDrainNodeLabelValue = "true"

	nodeDrainerName      = "node-drainer"
	nodeDrainerConfigKey = "config.toml"
	drainRequestAPIGroup = "nvsentinel.nvidia.com"
	drainRequestVersion  = "v1alpha1"
	drainRequestKind     = "DrainRequest"
	// drainRequestNodeLabel matches node-drainer's customdrain.NodeNameLabelKey.
	drainRequestNodeLabel        = "nvsentinel.nvidia.com/node-name"
	drainCompleteConditionType   = "Complete"
	drainCompleteConditionStatus = "True"
	drainCompleteReason          = "DrainFinished"
	drainCompleteMessage         = "test drain plugin marked the drain complete"
	conditionTypeField           = "type"
	// conditionStatusField is the condition's status key. The NVCRE helper owns that string.
	conditionStatusField         = nvcreStatusField
	conditionReasonField         = "reason"
	conditionLastTransitionField = "lastTransitionTime"
)

var drainRequestGVK = schema.GroupVersionKind{
	Group:   drainRequestAPIGroup,
	Version: drainRequestVersion,
	Kind:    drainRequestKind,
}

// CustomDrainTestContext is the cluster state that a custom drain test changes. TeardownCustomDrainTest puts it
// back.
type CustomDrainTestContext struct {
	NodeName      string
	TestNamespace string
	// Message is unique for each run, because the datastore keeps the events of earlier runs and the datastore
	// checks match on the message.
	Message  string
	PodNames []string

	done bool
}

// SetupCustomDrainTest labels a clean node for custom drain and runs the test pods on it in namespace. It registers
// TeardownCustomDrainTest with t.Cleanup, so the cluster is restored also when setup stops the test. The e2e
// framework skips the feature teardown in that case.
func SetupCustomDrainTest(
	ctx context.Context, t *testing.T, c *envconf.Config, namespace, messagePrefix string,
) *CustomDrainTestContext {
	t.Helper()

	client, err := c.NewClient()
	require.NoError(t, err)

	testCtx := &CustomDrainTestContext{
		TestNamespace: namespace,
		Message:       fmt.Sprintf("%s %d", messagePrefix, time.Now().UnixNano()),
	}

	t.Cleanup(func() { TeardownCustomDrainTest(ctx, t, c, testCtx) })

	testCtx.NodeName = SelectTestNodeFromUnusedPool(ctx, t, client)

	t.Logf("Creating test namespace: %s", namespace)
	require.NoError(t, CreateNamespace(ctx, client, namespace))

	EnableCustomDrainForNode(ctx, t, client, testCtx.NodeName)

	testCtx.PodNames = CreatePodsFromTemplate(ctx, t, client, "data/busybox-pods.yaml", testCtx.NodeName, namespace)
	WaitForPodsRunning(ctx, t, client, namespace, testCtx.PodNames)

	return testCtx
}

// TeardownCustomDrainTest puts back what SetupCustomDrainTest and the test changed. A second call does nothing, so
// both t.Cleanup and the feature teardown can call it.
func TeardownCustomDrainTest(ctx context.Context, t *testing.T, c *envconf.Config, testCtx *CustomDrainTestContext) {
	t.Helper()

	if testCtx == nil || testCtx.done {
		return
	}

	client, err := c.NewClient()
	require.NoError(t, err)

	testCtx.done = true

	if testCtx.NodeName == "" {
		return
	}

	// The deferred call still runs when a later step stops the test, so the removal of the custom drain label and
	// the DrainRequests is always attempted.
	defer TeardownCustomDrain(ctx, t, client, testCtx.NodeName)

	nodeCtx := context.WithValue(ctx, NDKeyNodeName, testCtx.NodeName)
	nodeCtx = context.WithValue(nodeCtx, NDKeyTestNamespace, testCtx.TestNamespace)

	TeardownNodeDrainer(nodeCtx, t, c)

	// TeardownNodeDrainer does not wait for fault-quarantine to lift the quarantine.
	AssertQuarantineState(ctx, t, client, testCtx.NodeName, QuarantineAssertion{
		ExpectCordoned:   false,
		AnnotationChecks: []AnnotationCheck{{Key: QuarantineHealthEventAnnotationKey, ShouldExist: false}},
	})
}

// EnableCustomDrainForNode labels nodeName so that node-drainer drains it with custom drain. It first checks that
// the node-drainer config selects that label. A test that replaces the node-drainer config turns custom drain off
// until it restores the config. The caller removes the label with TeardownCustomDrain.
func EnableCustomDrainForNode(ctx context.Context, t *testing.T, client klient.Client, nodeName string) {
	t.Helper()

	configMap := &v1.ConfigMap{}
	require.NoError(t, client.Resources().Get(ctx, nodeDrainerName, NVSentinelNamespace, configMap))
	require.Contains(t, configMap.Data[nodeDrainerConfigKey], CustomDrainNodeLabelKey,
		"node-drainer config should enable custom drain for nodes labelled %s", CustomDrainNodeLabelKey)

	t.Logf("Labelling node %s for custom drain", nodeName)
	require.NoError(t, SetNodeLabel(ctx, client, nodeName, CustomDrainNodeLabelKey, CustomDrainNodeLabelValue))
}

// TeardownCustomDrain removes the custom drain label from nodeName and deletes the DrainRequests left for it.
func TeardownCustomDrain(ctx context.Context, t *testing.T, client klient.Client, nodeName string) {
	t.Helper()

	if nodeName == "" {
		return
	}

	t.Logf("Removing the custom drain label from node %s", nodeName)
	assert.NoError(t, SetNodeLabel(ctx, client, nodeName, CustomDrainNodeLabelKey, ""))

	deleteDrainRequests(ctx, t, client, nodeName)
}

// WaitForDrainRequest returns the DrainRequest that node-drainer created for nodeName.
func WaitForDrainRequest(
	ctx context.Context, t *testing.T, client klient.Client, nodeName string,
) *unstructured.Unstructured {
	t.Helper()
	t.Logf("Waiting for a DrainRequest for node %s", nodeName)

	var found *unstructured.Unstructured

	require.Eventually(t, func() bool {
		items, err := listDrainRequests(ctx, client, nodeName)
		if err != nil {
			t.Logf("list DrainRequests: %v", err)

			return false
		}

		if len(items) == 0 {
			return false
		}

		found = items[0].DeepCopy()

		return true
	}, EventuallyWaitTimeout, WaitInterval, "DrainRequest should exist for node %s", nodeName)

	return found
}

// RequireDrainRequestForPod checks that drainRequest is for nodeName, lists podName in namespace, and belongs to
// the health event with message. The drain template copies the message into spec.reason. The node and pod names
// are the same in each run, so only the message tells a DrainRequest of this run apart from a leftover one.
func RequireDrainRequestForPod(
	t *testing.T, drainRequest *unstructured.Unstructured, nodeName, namespace, podName, message string,
) {
	t.Helper()

	gotNode, found, err := unstructured.NestedString(drainRequest.Object, "spec", "nodeName")
	require.NoError(t, err)
	require.True(t, found, "DrainRequest spec.nodeName is missing")
	require.Equal(t, nodeName, gotNode)

	gotReason, found, err := unstructured.NestedString(drainRequest.Object, "spec", "reason")
	require.NoError(t, err)
	require.True(t, found, "DrainRequest spec.reason is missing")
	require.Equal(t, message, gotReason, "DrainRequest %s is from another health event", drainRequest.GetName())

	pods, found, err := unstructured.NestedStringSlice(drainRequest.Object, "spec", "podsToDrain", namespace)
	require.NoError(t, err)
	require.True(t, found, "DrainRequest spec.podsToDrain is missing namespace %s", namespace)
	require.Contains(t, pods, podName)
}

// IsDrainRequestGone reports a DrainRequest that no longer exists. Other GET errors return false, so
// require.Never does not report a short API server error as a deletion.
func IsDrainRequestGone(ctx context.Context, client klient.Client, name string) bool {
	drainRequest := &unstructured.Unstructured{}
	drainRequest.SetGroupVersionKind(drainRequestGVK)

	err := client.Resources().Get(ctx, name, NVSentinelNamespace, drainRequest)

	return apierrors.IsNotFound(err)
}

// CompleteDrainRequest sets the Complete condition, the same way a drain plugin does when it finishes.
func CompleteDrainRequest(ctx context.Context, t *testing.T, client klient.Client, name string) {
	t.Helper()
	t.Logf("Marking DrainRequest %s complete", name)

	err := retry.RetryOnConflict(ConflictBackoff, func() error {
		current := &unstructured.Unstructured{}
		current.SetGroupVersionKind(drainRequestGVK)

		if err := client.Resources().Get(ctx, name, NVSentinelNamespace, current); err != nil {
			return err
		}

		conditions := []interface{}{drainCompleteCondition()}
		if err := unstructured.SetNestedSlice(current.Object, conditions, "status", "conditions"); err != nil {
			return err
		}

		return client.Resources().UpdateStatus(ctx, current)
	})
	require.NoError(t, err)
}

// WaitForNoDrainRequest waits until node-drainer has deleted the DrainRequest for nodeName.
func WaitForNoDrainRequest(ctx context.Context, t *testing.T, client klient.Client, nodeName string) {
	t.Helper()
	t.Logf("Waiting for the DrainRequest for node %s to be deleted", nodeName)

	require.Eventually(t, func() bool {
		items, err := listDrainRequests(ctx, client, nodeName)
		if err != nil {
			t.Logf("list DrainRequests: %v", err)

			return false
		}

		return len(items) == 0
	}, EventuallyWaitTimeout, WaitInterval, "DrainRequest should be deleted for node %s", nodeName)
}

func deleteDrainRequests(ctx context.Context, t *testing.T, client klient.Client, nodeName string) {
	t.Helper()

	items, err := listDrainRequests(ctx, client, nodeName)
	if err != nil {
		assert.NoError(t, err)

		return
	}

	for i := range items {
		err := client.Resources().Delete(ctx, &items[i])
		if apierrors.IsNotFound(err) {
			continue
		}

		assert.NoError(t, err, "delete DrainRequest %s", items[i].GetName())
	}
}

func listDrainRequests(
	ctx context.Context, client klient.Client, nodeName string,
) ([]unstructured.Unstructured, error) {
	list := &unstructured.UnstructuredList{}
	list.SetGroupVersionKind(drainRequestGVK)

	selector := fmt.Sprintf("%s=%s", drainRequestNodeLabel, nodeName)

	err := client.Resources(NVSentinelNamespace).List(ctx, list, resources.WithLabelSelector(selector))
	if err != nil {
		return nil, fmt.Errorf("list DrainRequests for node %s: %w", nodeName, err)
	}

	items := make([]unstructured.Unstructured, len(list.Items))
	copy(items, list.Items)

	return items, nil
}

func drainCompleteCondition() map[string]any {
	return map[string]any{
		conditionTypeField:           drainCompleteConditionType,
		conditionStatusField:         drainCompleteConditionStatus,
		conditionReasonField:         drainCompleteReason,
		fieldMessageKey:              drainCompleteMessage,
		conditionLastTransitionField: time.Now().UTC().Format(time.RFC3339),
	}
}
