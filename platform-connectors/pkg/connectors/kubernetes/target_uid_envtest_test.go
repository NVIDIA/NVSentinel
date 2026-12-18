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

package kubernetes

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"

	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	k8sstore "github.com/nvidia/nvsentinel/store-client/pkg/datastore/providers/kubernetes"
)

func registeredUID(t *testing.T, cli kubernetes.Interface, nodeName string) types.UID {
	t.Helper()

	node, err := cli.CoreV1().Nodes().Get(t.Context(), nodeName, metav1.GetOptions{})
	require.NoError(t, err)

	return node.UID
}

func TestK8sConnector_TargetUID_ProtectsConditionAndEventWrites(t *testing.T) {
	env, cli := setupEnvtest(t)
	defer env.Stop()

	ctx := t.Context()
	c := NewK8sConnector(cli, nil, nil, ctx, defaultConnectorConfig)
	c.EnableTargetUIDGuard()

	t.Run("stale clear and legacy mode", func(t *testing.T) {
		const node = "guarded-clear"

		createRegisteredNode(t, cli, node)
		report := syslogXIDBatch(node, "79")
		event := report.Events[0]
		event.Metadata = map[string]string{model.MetadataTargetNodeUID: string(registeredUID(t, cli, node))}
		require.NoError(t, c.ProcessBatch(ctx, report))
		require.Equal(t, corev1.ConditionTrue, xidCondition(t, cli, node).Status)

		event.Metadata[model.MetadataTargetNodeUID] = "old"
		event.IsHealthy = true
		retries, err := c.processHealthEventsWithRetry(ctx, report)
		require.ErrorIs(t, err, k8sstore.ErrTargetNodeUIDMismatch)
		require.Zero(t, retries)
		require.Equal(t, corev1.ConditionTrue, xidCondition(t, cli, node).Status)

		legacy := NewK8sConnector(cli, nil, nil, ctx, defaultConnectorConfig)
		require.NoError(t, legacy.ProcessBatch(ctx, report))
		require.Equal(t, corev1.ConditionFalse, xidCondition(t, cli, node).Status)
	})

	t.Run("same conditions on replacement between read and write", func(t *testing.T) {
		const name = "guarded-replacement"

		createRegisteredNode(t, cli, name)
		original, err := cli.CoreV1().Nodes().Get(ctx, name, metav1.GetOptions{})
		require.NoError(t, err)
		report := syslogXIDBatch(name, "79")
		report.Events[0].Metadata = map[string]string{model.MetadataTargetNodeUID: string(original.UID)}

		replace := sync.OnceFunc(func() {
			nodes := cli.CoreV1().Nodes()
			require.NoError(t, nodes.Delete(ctx, name, metav1.DeleteOptions{}))
			node, err := nodes.Create(ctx, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}}, metav1.CreateOptions{})
			require.NoError(t, err)
			node.Status.Conditions = original.Status.Conditions
			_, err = nodes.UpdateStatus(ctx, node, metav1.UpdateOptions{})
			require.NoError(t, err)
		})
		hooked := clientWithStatusWriteHook(t, env.Config, name, replace)
		guarded := NewK8sConnector(hooked, nil, nil, ctx, defaultConnectorConfig)
		guarded.EnableTargetUIDGuard()
		require.ErrorIs(t, guarded.ProcessBatch(ctx, report), k8sstore.ErrTargetNodeUIDMismatch)
		require.NotEqual(t, original.UID, registeredUID(t, cli, name))
		require.Nil(t, xidCondition(t, cli, name))
	})

	t.Run("Event identity and cache follow Node UID", func(t *testing.T) {
		const name = "guarded-event"

		createRegisteredNode(t, cli, name)
		report := syslogXIDBatch(name, "79")
		event := report.Events[0]
		event.IsFatal = false
		old := registeredUID(t, cli, name)
		event.Metadata = map[string]string{model.MetadataTargetNodeUID: string(old)}
		require.NoError(t, c.ProcessBatch(ctx, report))
		require.NoError(t, cli.CoreV1().Nodes().Delete(ctx, name, metav1.DeleteOptions{}))
		createRegisteredNode(t, cli, name)
		retries, err := c.processHealthEventsWithRetry(ctx, report)
		require.ErrorIs(t, err, k8sstore.ErrTargetNodeUIDMismatch)
		require.Zero(t, retries)

		replacement := registeredUID(t, cli, name)
		event.Metadata[model.MetadataTargetNodeUID] = string(replacement)
		require.NoError(t, c.ProcessBatch(ctx, report))

		events, err := cli.CoreV1().Events(DefaultNamespace).List(ctx, metav1.ListOptions{
			FieldSelector: "involvedObject.name=" + name,
		})
		require.NoError(t, err)
		require.Len(t, events.Items, 2)
		require.ElementsMatch(t, []types.UID{old, replacement},
			[]types.UID{events.Items[0].InvolvedObject.UID, events.Items[1].InvolvedObject.UID})
	})

	t.Run("guarded recovery also releases an initial unmarked event", func(t *testing.T) {
		const name = "guarded-legacy-recovery"

		createRegisteredNode(t, cli, name)
		report := syslogXIDBatch(name, "79")
		event := report.Events[0]
		event.IsFatal = false
		require.NoError(t, c.ProcessBatch(ctx, report))

		recovery := syslogXIDBatch(name, "79")
		recovery.Events[0].IsHealthy = true
		recovery.Events[0].Metadata = map[string]string{model.MetadataTargetNodeUID: "stale"}
		require.ErrorIs(t, c.ProcessBatch(ctx, recovery), k8sstore.ErrTargetNodeUIDMismatch)
		original := c.createK8sEvent(ctx, event)
		_, known := c.rememberedNodeEvent(name, original)
		require.True(t, known)

		recovery.Events[0].Metadata[model.MetadataTargetNodeUID] = string(registeredUID(t, cli, name))
		require.NoError(t, c.ProcessBatch(ctx, recovery))
		event.GeneratedTimestamp.Seconds++
		require.NoError(t, c.ProcessBatch(ctx, report))

		updated, err := cli.CoreV1().Events(DefaultNamespace).Get(ctx, original.Name, metav1.GetOptions{})
		require.NoError(t, err)
		require.Equal(t, int32(2), updated.Count)
	})
}
