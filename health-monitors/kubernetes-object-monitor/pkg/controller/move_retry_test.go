// Copyright (c) 2026, NVIDIA CORPORATION.  All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package controller_test

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/nvidia/nvsentinel/health-monitors/kubernetes-object-monitor/pkg/annotations"
	"github.com/nvidia/nvsentinel/health-monitors/kubernetes-object-monitor/pkg/config"
	"github.com/nvidia/nvsentinel/health-monitors/kubernetes-object-monitor/pkg/controller"
)

// Change a real API object at a specific boundary between two successful writes.
type nodeWriteHook struct {
	client.Client
	before func(*v1.Node) error
}

func (h *nodeWriteHook) Update(ctx context.Context, obj client.Object, opts ...client.UpdateOption) error {
	if node, ok := obj.(*v1.Node); ok && h.before != nil {
		if err := h.before(node); err != nil {
			return err
		}
	}
	return h.Client.Update(ctx, obj, opts...)
}

func configureJobReconciler(t *testing.T, s *testSetup, mgr *annotations.Manager) {
	t.Helper()
	policy := defaultGPUJobFailedPolicy()
	policy.HealthEvent.IsFatal = true
	gvk := schema.GroupVersionKind{Group: policy.Resource.Group, Version: policy.Resource.Version, Kind: policy.Resource.Kind}
	s.publisher = &mockPublisher{}
	s.reconciler = controller.NewResourceReconciler(s.k8sClient, s.evaluator, s.publisher, mgr, []config.Policy{policy}, gvk)
	matches, err := mgr.LoadMatchesByResource(s.ctx, s.k8sClient)
	require.NoError(t, err)
	s.reconciler.RestoreMatches(matches)
}

func setupJobHook(t *testing.T) (*testSetup, *nodeWriteHook) {
	t.Helper()
	p := defaultGPUJobFailedPolicy()
	p.HealthEvent.IsFatal = true
	s := setupTestWithCRD(t, []config.Policy{p}, gpuJobCRD())
	hook := &nodeWriteHook{Client: s.k8sClient}
	configureJobReconciler(t, s, annotations.NewManager(hook))
	return s, hook
}

func TestReconciler_DestinationReplacedDuringClear_HoldsSource(t *testing.T) {
	s, hook := setupJobHook(t)
	_, req := movingJob(t, s)
	var replacement *v1.Node
	hook.before = func(n *v1.Node) error {
		if n.Name == firstNode && n.Annotations[annotations.PendingKey] != "" && replacement == nil {
			require.NoError(t, s.k8sClient.Delete(s.ctx, &v1.Node{Name: nextNode}))
			replacement = createNode(t, s, nextNode, v1.ConditionTrue)
		}
		return nil
	}
	_, err := s.reconciler.Reconcile(s.ctx, req)
	require.ErrorIs(t, err, annotations.ErrTargetChanged)
	require.NotNil(t, replacement)
	require.Len(t, s.publisher.publishedEvents, 1)
	require.False(t, s.publisher.publishedEvents[0].isHealthy)
	require.NotEqual(t, string(replacement.UID), s.publisher.publishedEvents[0].resourceInfo.TargetNodeUID)
	saved, err := annotations.NewManager(s.k8sClient).GetMatches(s.ctx, firstNode)
	require.NoError(t, err)
	require.Contains(t, saved, jobKey)
	_, err = s.reconciler.Reconcile(s.ctx, req)
	require.NoError(t, err)
	events := s.publisher.publishedEvents
	require.Len(t, events, 3)
	require.False(t, events[1].isHealthy)
	require.Equal(t, string(replacement.UID), events[1].resourceInfo.TargetNodeUID)
	require.True(t, events[2].isHealthy)
	require.Equal(t, firstNode, events[2].nodeName)
}

func firstAssociation(t *testing.T, s *testSetup) (*unstructured.Unstructured, ctrl.Request, *v1.Node) {
	t.Helper()
	node := createNode(t, s, firstNode, v1.ConditionTrue)
	job := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "batch.nvidia.com/v1alpha1", "kind": "GPUJob",
		"metadata": map[string]any{"name": "moving", "namespace": "default"},
		"spec":     map[string]any{"nodeName": firstNode},
	}}
	require.NoError(t, s.k8sClient.Create(s.ctx, job))
	job.Object["status"] = map[string]any{"state": "Failed"}
	require.NoError(t, s.k8sClient.Status().Update(s.ctx, job))
	return job, ctrl.Request{Name: job.GetName(), Namespace: job.GetNamespace()}, node
}

func TestReconciler_FirstAssociation_PublishesResolvedNodeUID(t *testing.T) {
	s, _ := setupJobHook(t)
	_, req, node := firstAssociation(t, s)
	_, err := s.reconciler.Reconcile(s.ctx, req)
	require.NoError(t, err)
	require.Len(t, s.publisher.publishedEvents, 1)
	require.NotEmpty(t, node.UID)
	require.Equal(t, string(node.UID), s.publisher.publishedEvents[0].resourceInfo.TargetNodeUID)
}

func TestReconciler_AddRetryAfterLostClear_ReassertsMatch(t *testing.T) {
	s, hook := setupJobHook(t)
	job, req, node := firstAssociation(t, s)
	denied := errors.New("annotation unavailable")
	hook.before = func(n *v1.Node) error {
		if n.Annotations[annotations.AnnotationKey] != "" {
			return denied
		}
		return nil
	}
	_, err := s.reconciler.Reconcile(s.ctx, req)
	require.ErrorIs(t, err, denied)
	require.Len(t, s.publisher.publishedEvents, 1)
	job.Object["status"] = map[string]any{"state": "Pending"}
	require.NoError(t, s.k8sClient.Status().Update(s.ctx, job))
	s.publisher.failNode = firstNode
	s.publisher.failure = context.DeadlineExceeded
	_, err = s.reconciler.Reconcile(s.ctx, req)
	require.ErrorIs(t, err, denied)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	hook.before = nil
	s.publisher.failure = nil
	job.Object["status"] = map[string]any{"state": "Failed"}
	require.NoError(t, s.k8sClient.Status().Update(s.ctx, job))
	_, err = s.reconciler.Reconcile(s.ctx, req)
	require.NoError(t, err)
	require.Len(t, s.publisher.publishedEvents, 2)
	require.False(t, s.publisher.publishedEvents[1].isHealthy)
	require.Equal(t, string(node.UID), s.publisher.publishedEvents[1].resourceInfo.TargetNodeUID)
	require.NoError(t, s.k8sClient.Get(s.ctx, client.ObjectKey{Name: firstNode}, node))
	require.NotContains(t, node.Annotations, annotations.PendingKey)
	require.Contains(t, node.Annotations[annotations.AnnotationKey], jobKey)
}
