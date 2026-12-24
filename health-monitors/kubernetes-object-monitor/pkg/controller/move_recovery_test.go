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
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/validation"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/nvidia/nvsentinel/health-monitors/kubernetes-object-monitor/pkg/annotations"
	"github.com/nvidia/nvsentinel/health-monitors/kubernetes-object-monitor/pkg/config"
)

func saturate(t *testing.T, s *testSetup, name string) {
	t.Helper()
	node := new(v1.Node)
	require.NoError(t, s.k8sClient.Get(s.ctx, types.NamespacedName{Name: name}, node))
	const key = "example.com/padding"
	node.Annotations = map[string]string{key: strings.Repeat("x", validation.TotalAnnotationSizeLimitB-len(key))}
	require.NoError(t, s.k8sClient.Update(s.ctx, node))
}

func TestReconciler_RetryAfterNodeReplacement_RepublishBeforeRelease(t *testing.T) {
	p := defaultGPUJobFailedPolicy()
	p.HealthEvent.IsFatal = true
	s := setupTestWithCRD(t, []config.Policy{p}, gpuJobCRD())
	_, req := movingJob(t, s)
	s.publisher.failNode = firstNode
	s.publisher.failure = errors.New("interrupted release")
	_, err := s.reconciler.Reconcile(s.ctx, req)
	require.ErrorIs(t, err, s.publisher.failure)
	require.NoError(t, s.k8sClient.Delete(s.ctx, &v1.Node{Name: nextNode}))
	createNode(t, s, nextNode, v1.ConditionTrue)
	s.publisher.publishedEvents = nil
	s.publisher.failure = nil
	_, err = s.reconciler.Reconcile(s.ctx, req)
	require.NoError(t, err)
	require.NotEmpty(t, s.publisher.publishedEvents)
	require.Equal(t, nextNode, s.publisher.publishedEvents[0].nodeName)
	require.False(t, s.publisher.publishedEvents[0].isHealthy)
}

func TestReconciler_AnnotationFailureThenRestart_ClearsBoth(t *testing.T) {
	p := defaultGPUJobFailedPolicy()
	p.HealthEvent.IsFatal = true
	policies := []config.Policy{p}
	s := setupTestWithCRD(t, policies, gpuJobCRD())
	job, req := movingJob(t, s)
	saturate(t, s, nextNode)
	_, err := s.reconciler.Reconcile(s.ctx, req)
	require.Error(t, err)
	require.Len(t, s.publisher.publishedEvents, 1)
	require.NoError(t, s.k8sClient.Delete(s.ctx, job))
	s = restartReconcilerWithCRD(t, s, policies, gpuJobCRD())
	_, err = s.reconciler.Reconcile(s.ctx, req)
	require.NoError(t, err)
	var nodes []string
	for _, e := range s.publisher.publishedEvents {
		require.True(t, e.isHealthy)
		nodes = append(nodes, e.nodeName)
	}
	require.ElementsMatch(t, []string{firstNode, nextNode}, nodes)
}

func TestReconciler_RevertToPendingAdd_RetainOtherNode(t *testing.T) {
	p := defaultGPUJobFailedPolicy()
	p.HealthEvent.IsFatal = true
	s := setupTestWithCRD(t, []config.Policy{p}, gpuJobCRD())
	createNode(t, s, firstNode, v1.ConditionTrue)
	createNode(t, s, nextNode, v1.ConditionTrue)
	resource := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "batch.nvidia.com/v1alpha1", "kind": "GPUJob",
		"metadata": map[string]any{"name": "moving", "namespace": "default"},
		"spec":     map[string]any{"nodeName": firstNode},
	}}
	require.NoError(t, s.k8sClient.Create(s.ctx, resource))
	resource.Object["status"] = map[string]any{"state": "Failed"}
	require.NoError(t, s.k8sClient.Status().Update(s.ctx, resource))
	req := ctrl.Request{Name: resource.GetName(), Namespace: resource.GetNamespace()}
	setTarget := func(node string) {
		resource.Object["spec"] = map[string]any{"nodeName": node}
		require.NoError(t, s.k8sClient.Update(s.ctx, resource))
	}
	saturate(t, s, firstNode)
	setTarget(firstNode)
	_, err := s.reconciler.Reconcile(s.ctx, req)
	require.Error(t, err)
	s.publisher.failNode = firstNode
	s.publisher.failure = errors.New("interrupted release")
	setTarget(nextNode)
	_, err = s.reconciler.Reconcile(s.ctx, req)
	require.ErrorIs(t, err, s.publisher.failure)
	setTarget(firstNode)
	s.publisher.publishedEvents = nil
	_, err = s.reconciler.Reconcile(s.ctx, req)
	require.Error(t, err)
	state, err := annotations.NewManager(s.k8sClient).GetMatches(s.ctx, nextNode)
	require.NoError(t, err)
	require.Contains(t, state, jobKey)
	require.Empty(t, s.publisher.publishedEvents)
}

type recreateOnNotFound struct {
	client.Client
	create func()
}

func (c *recreateOnNotFound) Get(ctx context.Context, k client.ObjectKey, o client.Object, opts ...client.GetOption) error {
	err := c.Client.Get(ctx, k, o, opts...)
	if err != nil && client.IgnoreNotFound(err) == nil && c.create != nil {
		c.create()
		c.create = nil
	}
	return err
}

func TestReconciler_NodeNameReused_DropsPendingAnnotation(t *testing.T) {
	s := setupTest(t)
	createNode(t, s, firstNode, v1.ConditionFalse)
	req := ctrl.Request{Name: firstNode}
	saturate(t, s, firstNode)
	_, err := s.reconciler.Reconcile(s.ctx, req)
	require.Error(t, err)
	require.Len(t, s.publisher.publishedEvents, 1)
	require.NotEmpty(t, s.publisher.publishedEvents[0].resourceInfo.TargetNodeUID)
	require.NoError(t, s.k8sClient.Delete(s.ctx, &v1.Node{Name: firstNode}))
	s.reconciler.Client = &recreateOnNotFound{s.k8sClient, func() { createNode(t, s, firstNode, v1.ConditionTrue) }}
	_, err = s.reconciler.Reconcile(s.ctx, req)
	require.NoError(t, err)
	states, err := annotations.NewManager(s.k8sClient).GetMatches(s.ctx, firstNode)
	require.NoError(t, err)
	require.Empty(t, states)
}

func TestReconciler_RestartWithUnconfirmedMove_ReplaysBeforeRelease(t *testing.T) {
	p := defaultGPUJobFailedPolicy()
	p.HealthEvent.IsFatal = true
	policies := []config.Policy{p}
	setup := setupTestWithCRD(t, policies, gpuJobCRD())
	_, req := movingJob(t, setup)
	setup.publisher.failNode = nextNode
	setup.publisher.failure = errors.New("no confirmation")
	_, err := setup.reconciler.Reconcile(setup.ctx, req)
	require.ErrorIs(t, err, setup.publisher.failure)

	setup = restartReconcilerWithCRD(t, setup, policies, gpuJobCRD())
	_, err = setup.reconciler.Reconcile(setup.ctx, req)
	require.NoError(t, err)
	events := setup.publisher.publishedEvents
	require.Len(t, events, 2)
	for i, name := range []string{nextNode, firstNode} {
		node := new(v1.Node)
		require.NoError(t, setup.k8sClient.Get(setup.ctx, types.NamespacedName{Name: name}, node))
		require.Equal(t, name, events[i].nodeName)
		require.Equal(t, i == 1, events[i].isHealthy)
		require.Equal(t, string(node.UID), events[i].resourceInfo.TargetNodeUID)
		require.NotContains(t, node.Annotations, annotations.PendingKey)
	}
}

func TestReconciler_LostClearReply_ReassertsFaultOnReturn(t *testing.T) {
	for _, scenario := range []struct {
		name    string
		restart bool
	}{
		{name: "same process"},
		{name: "after restart", restart: true},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			p := defaultGPUJobFailedPolicy()
			p.HealthEvent.IsFatal = true
			policies := []config.Policy{p}
			s := setupTestWithCRD(t, policies, gpuJobCRD())
			job, req := movingJob(t, s)
			// The RPC error cannot distinguish a dropped request from a lost
			// reply after NodeHealth already cleared the fault on firstNode.
			s.publisher.failNode = firstNode
			s.publisher.failure = context.DeadlineExceeded
			_, err := s.reconciler.Reconcile(s.ctx, req)
			require.ErrorIs(t, err, context.DeadlineExceeded)
			require.Len(t, s.publisher.publishedEvents, 1)
			require.Equal(t, nextNode, s.publisher.publishedEvents[0].nodeName)
			s.publisher.failure = nil
			s.publisher.publishedEvents = nil

			job.Object["spec"] = map[string]any{"nodeName": firstNode}
			require.NoError(t, s.k8sClient.Update(s.ctx, job))
			if scenario.restart {
				s = restartReconcilerWithCRD(t, s, policies, gpuJobCRD())
			}

			_, err = s.reconciler.Reconcile(s.ctx, req)
			require.NoError(t, err)
			events := s.publisher.publishedEvents
			require.Len(t, events, 2)
			require.Equal(t, firstNode, events[0].nodeName)
			require.False(t, events[0].isHealthy)
			require.NotEmpty(t, events[0].resourceInfo.TargetNodeUID)
			require.Equal(t, nextNode, events[1].nodeName)
			require.True(t, events[1].isHealthy)
		})
	}
}

func TestReconciler_CompletedMove_RebindsOnNodeRecreation(t *testing.T) {
	setup := setupTestWithCRD(t, []config.Policy{defaultGPUJobFailedPolicy()}, gpuJobCRD())
	_, req := movingJob(t, setup)
	_, err := setup.reconciler.Reconcile(setup.ctx, req)
	require.NoError(t, err)
	require.NoError(t, setup.k8sClient.Delete(setup.ctx, &v1.Node{Name: nextNode}))
	replacement := createNode(t, setup, nextNode, v1.ConditionTrue)
	setup.publisher.publishedEvents = nil

	_, err = setup.reconciler.Reconcile(setup.ctx, req)
	require.NoError(t, err)
	require.Len(t, setup.publisher.publishedEvents, 1)
	event := setup.publisher.publishedEvents[0]
	require.False(t, event.isHealthy)
	require.Equal(t, string(replacement.UID), event.resourceInfo.TargetNodeUID)
}
