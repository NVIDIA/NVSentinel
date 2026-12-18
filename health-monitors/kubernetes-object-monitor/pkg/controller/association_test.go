// Copyright (c) 2025, NVIDIA CORPORATION.  All rights reserved.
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
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/validation"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"

	"github.com/nvidia/nvsentinel/commons/pkg/healthpub"
	"github.com/nvidia/nvsentinel/health-monitors/kubernetes-object-monitor/pkg/annotations"
	"github.com/nvidia/nvsentinel/health-monitors/kubernetes-object-monitor/pkg/config"
)

const (
	firstNode = "first-node"
	nextNode  = "next-node"
	jobKey    = "gpu-job-failed/default/moving"
)

func movingJob(t *testing.T, setup *testSetup) (*unstructured.Unstructured, ctrl.Request) {
	t.Helper()

	createNode(t, setup, firstNode, v1.ConditionTrue)
	createNode(t, setup, nextNode, v1.ConditionTrue)

	job := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "batch.nvidia.com/v1alpha1",
		"kind":       "GPUJob",
		"metadata":   map[string]any{"name": "moving", "namespace": "default"},
		"spec":       map[string]any{"nodeName": firstNode},
	}}
	require.NoError(t, setup.k8sClient.Create(setup.ctx, job))
	job.Object["status"] = map[string]any{"state": "Failed"}
	require.NoError(t, setup.k8sClient.Status().Update(setup.ctx, job))

	req := ctrl.Request{Name: job.GetName(), Namespace: job.GetNamespace()}
	_, err := setup.reconciler.Reconcile(setup.ctx, req)
	require.NoError(t, err)
	require.Len(t, setup.publisher.publishedEvents, 1)
	require.Equal(t, firstNode, setup.publisher.publishedEvents[0].nodeName)
	require.False(t, setup.publisher.publishedEvents[0].isHealthy)
	setup.publisher.publishedEvents = nil

	job.Object["spec"] = map[string]any{"nodeName": nextNode}
	require.NoError(t, setup.k8sClient.Update(setup.ctx, job))

	return job, req
}

func TestReconciler_DatabaseMode_IgnoresMissingAndRecreatedDestination(t *testing.T) {
	p := defaultGPUJobFailedPolicy()
	p.HealthEvent.IsFatal = true
	s := setupTestWithCRD(t, []config.Policy{p}, gpuJobCRD())
	s.reconciler.KeepInitialNode = true
	job, req := movingJob(t, s)

	require.NoError(t, s.k8sClient.Delete(s.ctx, &v1.Node{Name: nextNode}))
	_, err := s.reconciler.Reconcile(s.ctx, req)
	require.NoError(t, err)
	require.Empty(t, s.publisher.publishedEvents)

	createNode(t, s, nextNode, v1.ConditionTrue)
	_, err = s.reconciler.Reconcile(s.ctx, req)
	require.NoError(t, err)
	require.Empty(t, s.publisher.publishedEvents)

	manager := annotations.NewManager(s.k8sClient)
	matches, err := manager.GetMatches(s.ctx, firstNode)
	require.NoError(t, err)
	require.Contains(t, matches, jobKey)
	matches, err = manager.GetMatches(s.ctx, nextNode)
	require.NoError(t, err)
	require.Empty(t, matches)

	require.NoError(t, s.k8sClient.Delete(s.ctx, job))
	_, err = s.reconciler.Reconcile(s.ctx, req)
	require.NoError(t, err)
	require.Len(t, s.publisher.publishedEvents, 1)
	require.Equal(t, firstNode, s.publisher.publishedEvents[0].nodeName)
	require.True(t, s.publisher.publishedEvents[0].isHealthy)
}

func TestReconciler_DatabaseMode_ReassertsAfterLostClearOnlyOnSameUID(t *testing.T) {
	for _, replace := range []bool{false, true} {
		s := setupTest(t)
		s.reconciler.KeepInitialNode = true
		createNode(t, s, firstNode, v1.ConditionFalse)
		req := ctrl.Request{Name: firstNode}
		_, err := s.reconciler.Reconcile(s.ctx, req)
		require.NoError(t, err)
		require.Len(t, s.publisher.publishedEvents, 1)
		s.publisher.publishedEvents = nil

		updateNodeStatus(t, s, firstNode, v1.ConditionTrue)
		s.publisher.failNode = firstNode
		s.publisher.failure = errors.New("clear reply lost")
		_, err = s.reconciler.Reconcile(s.ctx, req)
		require.ErrorIs(t, err, s.publisher.failure)
		s.publisher.failure = nil

		if replace {
			require.NoError(t, s.k8sClient.Delete(s.ctx, &v1.Node{Name: firstNode}))
			createNode(t, s, firstNode, v1.ConditionFalse)
		} else {
			updateNodeStatus(t, s, firstNode, v1.ConditionFalse)
		}

		_, err = s.reconciler.Reconcile(s.ctx, req)
		require.NoError(t, err)
		if replace {
			require.Empty(t, s.publisher.publishedEvents)
		} else {
			require.Len(t, s.publisher.publishedEvents, 1)
			require.False(t, s.publisher.publishedEvents[0].isHealthy)
		}
	}
}

func TestReconciler_DatabaseMode_RematchAfterLostClearKeepsOriginalNode(t *testing.T) {
	for _, tc := range []struct {
		name    string
		replace bool
	}{
		{name: "same original node"},
		{name: "original name reused", replace: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			policies := []config.Policy{defaultGPUJobFailedPolicy()}
			s := setupTestWithCRD(t, policies, gpuJobCRD())
			s.reconciler.KeepInitialNode = true
			job, req := movingJob(t, s)

			original := &v1.Node{}
			require.NoError(t, s.k8sClient.Get(s.ctx, types.NamespacedName{Name: firstNode}, original))

			job.Object["status"] = map[string]any{"state": "Pending"}
			require.NoError(t, s.k8sClient.Status().Update(s.ctx, job))
			s.publisher.failNode = firstNode
			s.publisher.failure = errors.New("clear reply lost")
			_, err := s.reconciler.Reconcile(s.ctx, req)
			require.ErrorIs(t, err, s.publisher.failure)

			// Restore the pending clear before the job matches again on the other node.
			s = restartReconcilerWithCRD(t, s, policies, gpuJobCRD())
			s.reconciler.KeepInitialNode = true
			if tc.replace {
				require.NoError(t, s.k8sClient.Delete(s.ctx, original))
				createNode(t, s, firstNode, v1.ConditionTrue)
			}

			job.Object["status"] = map[string]any{"state": "Failed"}
			require.NoError(t, s.k8sClient.Status().Update(s.ctx, job))
			_, err = s.reconciler.Reconcile(s.ctx, req)
			require.NoError(t, err)
			if tc.replace {
				require.Empty(t, s.publisher.publishedEvents)
				return
			}

			require.Len(t, s.publisher.publishedEvents, 1)
			event := s.publisher.publishedEvents[0]
			require.False(t, event.isHealthy)
			require.Equal(t, firstNode, event.nodeName)
			require.Equal(t, string(original.UID), event.resourceInfo.TargetNodeUID)

			_, err = s.reconciler.Reconcile(s.ctx, req)
			require.NoError(t, err)
			require.Len(t, s.publisher.publishedEvents, 1)
		})
	}
}

func TestReconciler_MatchedResourceMoves_RetriesBeforeClearingOldNode(t *testing.T) {
	policies := []config.Policy{defaultGPUJobFailedPolicy()}
	setup := setupTestWithCRD(t, policies, gpuJobCRD())
	_, req := movingJob(t, setup)
	manager := annotations.NewManager(setup.k8sClient)
	failure := errors.New("publisher unavailable")
	setup.publisher.failNode = nextNode
	setup.publisher.failure = healthpub.ErrPublishRejected

	_, err := setup.reconciler.Reconcile(setup.ctx, req)
	require.NoError(t, err)
	require.Empty(t, setup.publisher.publishedEvents)

	setup.publisher.failure = failure
	_, err = setup.reconciler.Reconcile(setup.ctx, req)
	require.ErrorIs(t, err, failure)
	require.Empty(t, setup.publisher.publishedEvents)

	setup.publisher.failNode = firstNode
	_, err = setup.reconciler.Reconcile(setup.ctx, req)
	require.ErrorIs(t, err, failure)
	require.Len(t, setup.publisher.publishedEvents, 1)
	require.Equal(t, nextNode, setup.publisher.publishedEvents[0].nodeName)
	require.False(t, setup.publisher.publishedEvents[0].isHealthy)

	for _, node := range []string{firstNode, nextNode} {
		matches, readErr := manager.GetMatches(setup.ctx, node)
		require.NoError(t, readErr)
		require.Contains(t, matches, jobKey)
	}

	setup = restartReconcilerWithCRD(t, setup, policies, gpuJobCRD())
	_, err = setup.reconciler.Reconcile(setup.ctx, req)
	require.NoError(t, err)
	require.Len(t, setup.publisher.publishedEvents, 1)
	require.True(t, setup.publisher.publishedEvents[0].isHealthy)
	require.Equal(t, firstNode, setup.publisher.publishedEvents[0].nodeName)

	_, err = setup.reconciler.Reconcile(setup.ctx, req)
	require.NoError(t, err)
	require.Len(t, setup.publisher.publishedEvents, 1)
}

func TestReconciler_MatchedResourceMoves_KeepsBothUntilVerified(t *testing.T) {
	p := defaultGPUJobFailedPolicy()
	p.RecoveryPredicate = &config.PredicateSpec{Expression: `resource.status.state == "Verified"`}
	policies := []config.Policy{p}
	setup := setupTestWithCRD(t, policies, gpuJobCRD())
	job, req := movingJob(t, setup)

	_, err := setup.reconciler.Reconcile(setup.ctx, req)
	require.NoError(t, err)
	require.Len(t, setup.publisher.publishedEvents, 1)
	require.Equal(t, nextNode, setup.publisher.publishedEvents[0].nodeName)
	require.False(t, setup.publisher.publishedEvents[0].isHealthy)

	setup = restartReconcilerWithCRD(t, setup, policies, gpuJobCRD())
	job.Object["status"] = map[string]any{"state": "Pending"}
	require.NoError(t, setup.k8sClient.Status().Update(setup.ctx, job))
	_, err = setup.reconciler.Reconcile(setup.ctx, req)
	require.NoError(t, err)
	require.Empty(t, setup.publisher.publishedEvents)

	job.Object["status"] = map[string]any{"state": "Verified"}
	require.NoError(t, setup.k8sClient.Status().Update(setup.ctx, job))
	_, err = setup.reconciler.Reconcile(setup.ctx, req)
	require.NoError(t, err)
	require.Len(t, setup.publisher.publishedEvents, 2)

	var nodes []string

	for _, event := range setup.publisher.publishedEvents {
		require.True(t, event.isHealthy)
		require.Equal(t, job.GetName(), event.resourceInfo.Name)
		nodes = append(nodes, event.nodeName)
	}

	require.ElementsMatch(t, []string{firstNode, nextNode}, nodes)
}

func TestReconciler_MatchedResourceMoves_DeletionRetriesOnlyFailedRelease(t *testing.T) {
	p := defaultGPUJobFailedPolicy()
	p.RecoveryPredicate = &config.PredicateSpec{Expression: "false"}
	policies := []config.Policy{p}
	setup := setupTestWithCRD(t, policies, gpuJobCRD())
	job, req := movingJob(t, setup)
	_, err := setup.reconciler.Reconcile(setup.ctx, req)
	require.NoError(t, err)

	require.NoError(t, setup.k8sClient.Delete(setup.ctx, job))
	setup = restartReconcilerWithCRD(t, setup, policies, gpuJobCRD())
	setup.publisher.failNode = firstNode
	setup.publisher.failure = errors.New("publish unavailable")
	_, err = setup.reconciler.Reconcile(setup.ctx, req)
	require.ErrorIs(t, err, setup.publisher.failure)
	require.Len(t, setup.publisher.publishedEvents, 1)
	require.True(t, setup.publisher.publishedEvents[0].isHealthy)
	require.Equal(t, nextNode, setup.publisher.publishedEvents[0].nodeName)

	setup = restartReconcilerWithCRD(t, setup, policies, gpuJobCRD())
	_, err = setup.reconciler.Reconcile(setup.ctx, req)
	require.NoError(t, err)
	require.Len(t, setup.publisher.publishedEvents, 1)
	require.True(t, setup.publisher.publishedEvents[0].isHealthy)
	require.Equal(t, firstNode, setup.publisher.publishedEvents[0].nodeName)

	_, err = setup.reconciler.Reconcile(setup.ctx, req)
	require.NoError(t, err)
	require.Len(t, setup.publisher.publishedEvents, 1)
}

func TestReconciler_MatchedResourceMoves_AnnotationRetryKeepsDeliveredFault(t *testing.T) {
	policies := []config.Policy{defaultGPUJobFailedPolicy()}
	setup := setupTestWithCRD(t, policies, gpuJobCRD())
	_, req := movingJob(t, setup)
	node := &v1.Node{}
	require.NoError(t, setup.k8sClient.Get(setup.ctx, types.NamespacedName{Name: nextNode}, node))

	// Fill the node annotation budget so that only the annotation write fails.
	const padding = "example.com/padding"
	node.Annotations = map[string]string{padding: strings.Repeat("x", validation.TotalAnnotationSizeLimitB-len(padding))}
	require.NoError(t, setup.k8sClient.Update(setup.ctx, node))

	_, err := setup.reconciler.Reconcile(setup.ctx, req)
	require.True(t, apierrors.IsInvalid(err))
	require.Len(t, setup.publisher.publishedEvents, 1)
	require.Equal(t, nextNode, setup.publisher.publishedEvents[0].nodeName)
	require.False(t, setup.publisher.publishedEvents[0].isHealthy)

	// A repeated annotation failure still holds the previous match.
	_, err = setup.reconciler.Reconcile(setup.ctx, req)
	require.True(t, apierrors.IsInvalid(err))
	require.Len(t, setup.publisher.publishedEvents, 1)

	delete(node.Annotations, padding)
	require.NoError(t, setup.k8sClient.Update(setup.ctx, node))
	_, err = setup.reconciler.Reconcile(setup.ctx, req)
	require.NoError(t, err)
	require.Len(t, setup.publisher.publishedEvents, 2)
	require.Equal(t, firstNode, setup.publisher.publishedEvents[1].nodeName)
	require.True(t, setup.publisher.publishedEvents[1].isHealthy)

	setup = restartReconcilerWithCRD(t, setup, policies, gpuJobCRD())
	_, err = setup.reconciler.Reconcile(setup.ctx, req)
	require.NoError(t, err)
	require.Empty(t, setup.publisher.publishedEvents)
}

func TestReconciler_MatchedResourceMoves_WaitsForLiveReplacement(t *testing.T) {
	for _, tc := range []struct {
		name                  string
		recreateDuringPublish bool
	}{
		{name: "target not yet created"},
		{name: "target replaced during publication", recreateDuringPublish: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			policies := []config.Policy{defaultGPUJobFailedPolicy()}
			setup := setupTestWithCRD(t, policies, gpuJobCRD())
			_, req := movingJob(t, setup)
			manager := annotations.NewManager(setup.k8sClient)
			remove := func() {
				require.NoError(t, setup.k8sClient.Delete(setup.ctx, &v1.Node{Name: nextNode}))
			}

			if tc.recreateDuringPublish {
				setup.publisher.onPublish = func(nodeName string) {
					require.Equal(t, nextNode, nodeName)
					remove()
					createNode(t, setup, nextNode, v1.ConditionTrue)
				}
			} else {
				remove()
			}

			_, err := setup.reconciler.Reconcile(setup.ctx, req)
			require.Error(t, err)
			if tc.recreateDuringPublish {
				require.Len(t, setup.publisher.publishedEvents, 1)
				require.False(t, setup.publisher.publishedEvents[0].isHealthy)
				setup.publisher.onPublish = nil
				setup.publisher.publishedEvents = nil
			} else {
				require.True(t, apierrors.IsNotFound(err))
				require.Empty(t, setup.publisher.publishedEvents)
				createNode(t, setup, nextNode, v1.ConditionTrue)
			}

			prev, err := manager.GetMatches(setup.ctx, firstNode)
			require.NoError(t, err)
			require.Contains(t, prev, jobKey)
			current, err := manager.GetMatches(setup.ctx, nextNode)
			require.NoError(t, err)
			require.NotContains(t, current, jobKey)

			_, err = setup.reconciler.Reconcile(setup.ctx, req)
			require.NoError(t, err)
			require.Len(t, setup.publisher.publishedEvents, 2)
			require.Equal(t, nextNode, setup.publisher.publishedEvents[0].nodeName)
			require.False(t, setup.publisher.publishedEvents[0].isHealthy)
			require.Equal(t, firstNode, setup.publisher.publishedEvents[1].nodeName)
			require.True(t, setup.publisher.publishedEvents[1].isHealthy)

			setup = restartReconcilerWithCRD(t, setup, policies, gpuJobCRD())
			_, err = setup.reconciler.Reconcile(setup.ctx, req)
			require.NoError(t, err)
			require.Empty(t, setup.publisher.publishedEvents)
		})
	}
}
