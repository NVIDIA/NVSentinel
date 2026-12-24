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
	"testing"

	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"

	"github.com/nvidia/nvsentinel/commons/pkg/healthpub"
	"github.com/nvidia/nvsentinel/health-monitors/kubernetes-object-monitor/pkg/annotations"
)

func TestReconciler_RejectedClear_RetriesOtherNode(t *testing.T) {
	tests := []struct {
		name         string
		rejectedNode string
		timeoutNode  string
	}{
		{
			name:         "first node rejected and second node times out",
			rejectedNode: firstNode,
			timeoutNode:  nextNode,
		},
		{
			name:         "second node rejected and first node times out",
			rejectedNode: nextNode,
			timeoutNode:  firstNode,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			s, hook := setupJobHook(t)
			job, req := movingJob(t, s)

			// Reject clear on firstNode so both nodes remain associated after the move.
			s.publisher.failNode = firstNode
			s.publisher.failure = healthpub.ErrPublishRejected
			_, err := s.reconciler.Reconcile(s.ctx, req)
			require.NoError(t, err)
			require.Len(t, s.publisher.publishedEvents, 1)
			require.Equal(t, nextNode, s.publisher.publishedEvents[0].nodeName)
			s.publisher.publishedEvents = nil

			// Transition job to Pending so both nodes need a clear.
			job.Object["status"] = map[string]any{"state": "Pending"}
			require.NoError(t, s.k8sClient.Status().Update(s.ctx, job))

			s.publisher.failNode = tc.rejectedNode
			s.publisher.failure = healthpub.ErrPublishRejected

			failed := false
			hook.before = func(n *v1.Node) error {
				if n.Name == tc.timeoutNode {
					failed = true
					return context.DeadlineExceeded
				}
				return nil
			}

			_, err = s.reconciler.Reconcile(s.ctx, req)
			require.True(t, failed)
			require.ErrorIs(t, err, context.DeadlineExceeded)
			require.NotErrorIs(t, err, healthpub.ErrPublishRejected)

			// Both associations are retained until their clears are confirmed.
			mgr := annotations.NewManager(s.k8sClient)
			for _, node := range []string{firstNode, nextNode} {
				matches, readErr := mgr.GetMatches(s.ctx, node)
				require.NoError(t, readErr)
				require.Contains(t, matches, jobKey)
			}

			// Subsequent retry succeeds on timeoutNode while rejectedNode still rejects.
			hook.before = nil
			_, err = s.reconciler.Reconcile(s.ctx, req)
			require.NoError(t, err)
			require.Len(t, s.publisher.publishedEvents, 1)
			require.Equal(t, tc.timeoutNode, s.publisher.publishedEvents[0].nodeName)
			require.True(t, s.publisher.publishedEvents[0].isHealthy)

			// timeoutNode is cleared; rejectedNode retains its association.
			clearedMatches, err := mgr.GetMatches(s.ctx, tc.timeoutNode)
			require.NoError(t, err)
			require.NotContains(t, clearedMatches, jobKey)

			retainedMatches, err := mgr.GetMatches(s.ctx, tc.rejectedNode)
			require.NoError(t, err)
			require.Contains(t, retainedMatches, jobKey)
		})
	}
}

func TestReconciler_RejectedClearAlone_DoesNotRetry(t *testing.T) {
	s, _ := setupJobHook(t)
	job, req := movingJob(t, s)

	s.publisher.failNode = firstNode
	s.publisher.failure = healthpub.ErrPublishRejected
	_, err := s.reconciler.Reconcile(s.ctx, req)
	require.NoError(t, err)
	s.publisher.publishedEvents = nil

	job.Object["status"] = map[string]any{"state": "Pending"}
	require.NoError(t, s.k8sClient.Status().Update(s.ctx, job))

	_, err = s.reconciler.Reconcile(s.ctx, req)
	require.NoError(t, err)
	require.Len(t, s.publisher.publishedEvents, 1)
	require.Equal(t, nextNode, s.publisher.publishedEvents[0].nodeName)
	require.True(t, s.publisher.publishedEvents[0].isHealthy)

	mgr := annotations.NewManager(s.k8sClient)
	firstMatches, err := mgr.GetMatches(s.ctx, firstNode)
	require.NoError(t, err)
	require.Contains(t, firstMatches, jobKey)

	nextMatches, err := mgr.GetMatches(s.ctx, nextNode)
	require.NoError(t, err)
	require.NotContains(t, nextMatches, jobKey)
}
