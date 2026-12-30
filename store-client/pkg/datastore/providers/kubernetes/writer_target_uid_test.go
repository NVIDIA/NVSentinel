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
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/store-client/api/v1alpha1"
)

func targetUID(uid types.UID) eventOpt {
	return metadata(model.MetadataTargetNodeUID, string(uid))
}

func TestApplyHealthEvents_TargetNodeUID_RejectsStaleReportsAndClears(t *testing.T) {
	node, old := newNode(t)
	current := replaceNode(t, node)
	w, _ := newTestWriter()

	result, err := w.ApplyHealthEvents(t.Context(), 1, []*protos.HealthEvent{unhealthy(node, targetUID(old))})
	require.ErrorIs(t, err, ErrTargetNodeUIDMismatch)
	require.Empty(t, result.Writes)
	require.True(t, apierrors.IsNotFound(testClient.Get(t.Context(), client.ObjectKey{Name: node}, &v1alpha1.NodeHealth{})))

	apply(t, w, 1, unhealthy(node, targetUID(current)))
	stored := get(t, node)
	require.Equal(t, current, stored.OwnerReferences[0].UID)
	require.Empty(t, faults(t, stored)["48"].Attributes)

	for _, event := range []*protos.HealthEvent{
		unhealthy(node, targetUID(old)),
		healthy(node, targetUID(old)),
		healthy(node, targetUID("")),
	} {
		result, err = w.ApplyHealthEvents(t.Context(), 1, []*protos.HealthEvent{event})
		require.ErrorIs(t, err, ErrTargetNodeUIDMismatch)
		require.Empty(t, result.Writes)
		require.Equal(t, stored.ResourceVersion, get(t, node).ResourceVersion)
	}

	apply(t, w, 1, healthy(node, targetUID(current)))
	require.Empty(t, faults(t, get(t, node)))
	apply(t, w, 1, unhealthy(node))
	require.Contains(t, faults(t, get(t, node)), "48")
}

func TestApplyHealthEvents_TargetNodeUID_MissingOrInvalidNodeFailsClosed(t *testing.T) {
	valid, _ := newNode(t)
	w, _ := newTestWriter()
	for _, name := range []string{"no-such-node", ""} {
		result, err := w.ApplyHealthEvents(t.Context(), 1, []*protos.HealthEvent{
			unhealthy(name, targetUID("old")), unhealthy(valid),
		})
		require.ErrorIs(t, err, ErrTargetNodeUIDMismatch)
		require.Contains(t, faults(t, get(t, valid)), "48")
		require.Zero(t, result.NoRoom)
		apply(t, w, 1, healthy(name), healthy(valid))
	}
}

func TestApplyHealthEvents_TargetNodeUID_RejectsWholeNodeOnContradictoryTargets(t *testing.T) {
	node, uid := newNode(t)
	w, _ := newTestWriter()
	result, err := w.ApplyHealthEvents(t.Context(), 1, []*protos.HealthEvent{
		unhealthy(node, targetUID(uid)), unhealthy(node, targetUID("other"), codes("79")),
	})
	require.ErrorIs(t, err, ErrTargetNodeUIDMismatch)
	require.Empty(t, result.Writes)
}

func TestApplyQueuedHealthEvents_TargetNodeUID_StaleRepeatCannotShareRead(t *testing.T) {
	node, uid := newNode(t)
	w, clock := newTestWriter()
	report := unhealthy(node, targetUID(uid))
	queued := clock.Now()
	clock.Add(time.Second)
	apply(t, w, 1, report)
	old := get(t, node)
	replaceNode(t, node)

	result, err := w.ApplyQueuedHealthEvents(t.Context(), 1, []*protos.HealthEvent{report}, queued)
	require.ErrorIs(t, err, ErrTargetNodeUIDMismatch)
	require.Empty(t, result.Writes)
	require.Equal(t, old.ResourceVersion, get(t, node).ResourceVersion)
	_, err = w.ApplyHealthEvents(t.Context(), 1, []*protos.HealthEvent{unhealthy(node)})
	require.ErrorIs(t, err, ErrEarlierNode)
}

// beforePatch interleaves another real API write between the writer's read and JSON patch.
type beforePatch struct {
	client.Client
	once func()
}

func (c *beforePatch) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	if c.once != nil {
		hook := c.once
		c.once = nil
		hook()
	}

	return c.Client.Patch(ctx, obj, patch, opts...)
}

func TestApplyHealthEvents_TargetNodeUID_PatchConflictRechecksUID(t *testing.T) {
	for _, replace := range []bool{true, false} {
		node, uid := newNode(t)
		w, _ := newTestWriter()
		other, _ := newTestWriter()
		apply(t, w, 1, unhealthy(node))
		w.client = &beforePatch{Client: testClient, once: func() {
			if replace {
				replaceNode(t, node)
				require.NoError(t, testClient.Delete(t.Context(), get(t, node)))
				apply(t, other, 1, unhealthy(node))
			}
			apply(t, other, 1, unhealthy(node, codes("79")))
		}}

		result, err := w.ApplyHealthEvents(t.Context(), 1, []*protos.HealthEvent{healthy(node, targetUID(uid))})
		if replace {
			require.ErrorIs(t, err, ErrTargetNodeUIDMismatch)
			require.Empty(t, result.Writes)
			require.Contains(t, faults(t, get(t, node)), "48")
		} else {
			require.NoError(t, err)
			require.NotContains(t, faults(t, get(t, node)), "48")
		}
		require.Contains(t, faults(t, get(t, node)), "79")
	}
}

func TestApplyHealthEvents_TargetNodeUID_TerminatingNodeRejected(t *testing.T) {
	node, uid := newNode(t)
	target := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: node}}
	require.NoError(t, testClient.Get(t.Context(), client.ObjectKey{Name: node}, target))
	target.Finalizers = []string{"example.com/block"}
	require.NoError(t, testClient.Update(t.Context(), target))
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		require.NoError(t, testClient.Get(ctx, client.ObjectKey{Name: node}, target))
		target.Finalizers = nil
		require.NoError(t, testClient.Update(ctx, target))
	})
	require.NoError(t, testClient.Delete(t.Context(), target))
	w, _ := newTestWriter()
	_, err := w.ApplyHealthEvents(t.Context(), 1, []*protos.HealthEvent{unhealthy(node, targetUID(uid))})
	require.ErrorIs(t, err, ErrTargetNodeUIDMismatch)
}

func TestApplyHealthEvents_TargetNodeUID_ChangedOwnerBlocksPatch(t *testing.T) {
	node, uid := newNode(t)
	w, _ := newTestWriter()
	apply(t, w, 1, unhealthy(node))
	w.client = &beforePatch{Client: testClient, once: func() {
		// OwnerReferences alone do not change generation.
		nh := get(t, node)
		nh.OwnerReferences[0].UID = "other"
		require.NoError(t, testClient.Update(t.Context(), nh))
	}}

	result, err := w.ApplyHealthEvents(t.Context(), 1, []*protos.HealthEvent{healthy(node, targetUID(uid))})
	require.ErrorIs(t, err, ErrEarlierNode)
	require.Empty(t, result.Writes)
	require.Contains(t, faults(t, get(t, node)), "48")
}

func TestApplyHealthEvents_TargetNodeUID_RejectsDeliveryIfNodeReplacedDuringWrite(t *testing.T) {
	node, uid := newNode(t)
	w, _ := newTestWriter()
	apply(t, w, 1, unhealthy(node))
	w.client = &beforePatch{Client: testClient, once: func() {
		// The orphaned NodeHealth can still accept a write until garbage collection.
		replaceNode(t, node)
	}}

	result, err := w.ApplyHealthEvents(t.Context(), 1, []*protos.HealthEvent{unhealthy(node, targetUID(uid), codes("79"))})
	require.ErrorIs(t, err, ErrTargetNodeUIDMismatch)
	require.Empty(t, result.Writes)
	require.Equal(t, uid, get(t, node).OwnerReferences[0].UID)
}
