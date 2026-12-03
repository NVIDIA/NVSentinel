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
