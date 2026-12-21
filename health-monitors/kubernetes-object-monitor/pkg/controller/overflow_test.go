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
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/validation"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/nvidia/nvsentinel/health-monitors/kubernetes-object-monitor/pkg/annotations"
	"github.com/nvidia/nvsentinel/health-monitors/kubernetes-object-monitor/pkg/config"
	"github.com/nvidia/nvsentinel/health-monitors/kubernetes-object-monitor/pkg/controller"
)

func createRecovery(t *testing.T, s *testSetup) client.ObjectKey {
	t.Helper()
	cm := &v1.ConfigMap{Name: "monitor-recovery", Namespace: "default"}
	require.NoError(t, s.k8sClient.Create(s.ctx, cm))
	key := client.ObjectKeyFromObject(cm)
	restoreRecovery(t, s, key)
	return key
}

func restoreRecovery(t *testing.T, s *testSetup, key client.ObjectKey) {
	t.Helper()
	mgr := annotations.NewManager(s.k8sClient)
	require.NoError(t, mgr.SetRecoveryConfigMap(key))
	configureJobReconciler(t, s, mgr)
}

func recoveryData(t *testing.T, s *testSetup, key client.ObjectKey) map[string]string {
	t.Helper()
	cm := new(v1.ConfigMap)
	require.NoError(t, s.k8sClient.Get(s.ctx, key, cm))
	return cm.Data
}

func TestReconciler_FullTarget_RestartWithoutSourceClearsDestination(t *testing.T) {
	s, _ := setupJobHook(t)
	key := createRecovery(t, s)
	job, req := movingJob(t, s)
	saturate(t, s, nextNode)
	target := new(v1.Node)
	require.NoError(t, s.k8sClient.Get(s.ctx, client.ObjectKey{Name: nextNode}, target))
	_, err := s.reconciler.Reconcile(s.ctx, req)
	require.True(t, apierrors.IsInvalid(err), "%v", err)
	require.Len(t, s.publisher.publishedEvents, 1)
	require.False(t, s.publisher.publishedEvents[0].isHealthy)
	require.Contains(t, recoveryData(t, s, key)["pending.json"], string(target.UID))
	require.NoError(t, s.k8sClient.Delete(s.ctx, &v1.Node{Name: firstNode}))
	require.NoError(t, s.k8sClient.Delete(s.ctx, job))
	restoreRecovery(t, s, key)
	_, err = s.reconciler.Reconcile(s.ctx, req)
	require.NoError(t, err)
	require.Len(t, s.publisher.publishedEvents, 1)
	clear := s.publisher.publishedEvents[0]
	require.True(t, clear.isHealthy)
	require.Equal(t, nextNode, clear.nodeName)
	require.Equal(t, string(target.UID), clear.resourceInfo.TargetNodeUID)
	require.Empty(t, recoveryData(t, s, key))
	restoreRecovery(t, s, key)
	_, err = s.reconciler.Reconcile(s.ctx, req)
	require.NoError(t, err)
	require.Empty(t, s.publisher.publishedEvents)
}

func TestReconciler_FullMatch_AmbiguousRecoverySurvivesRestart(t *testing.T) {
	s, _ := setupJobHook(t)
	key := createRecovery(t, s)
	job, req, node := firstAssociation(t, s)
	_, err := s.reconciler.Reconcile(s.ctx, req)
	require.NoError(t, err)
	require.NoError(t, s.k8sClient.Get(s.ctx, client.ObjectKey{Name: firstNode}, node))

	const padding = "example.com/padding"
	space := validation.TotalAnnotationSizeLimitB - len(padding)
	for k, v := range node.Annotations {
		space -= len(k) + len(v)
	}
	node.Annotations[padding] = strings.Repeat("x", space)
	require.NoError(t, s.k8sClient.Update(s.ctx, node))
	require.NoError(t, s.k8sClient.Delete(s.ctx, job))
	s.publisher.failNode = firstNode
	s.publisher.failure = context.DeadlineExceeded
	_, err = s.reconciler.Reconcile(s.ctx, req)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Contains(t, recoveryData(t, s, key)["pending.json"], string(node.UID))
	restoreRecovery(t, s, key)
	_, err = s.reconciler.Reconcile(s.ctx, req)
	require.NoError(t, err)
	require.Len(t, s.publisher.publishedEvents, 1)
	require.True(t, s.publisher.publishedEvents[0].isHealthy)
	require.Empty(t, recoveryData(t, s, key))
	require.NoError(t, s.k8sClient.Get(s.ctx, client.ObjectKey{Name: firstNode}, node))
	require.NotContains(t, node.Annotations, annotations.AnnotationKey)
	require.Len(t, node.Annotations[padding], space)
}

func TestReconciler_OverflowWriteFails_RetainsSourceWithoutPublishing(t *testing.T) {
	s, _ := setupJobHook(t)
	key := createRecovery(t, s)
	_, req := movingJob(t, s)
	saturate(t, s, nextNode)
	require.NoError(t, s.k8sClient.Delete(s.ctx, &v1.ConfigMap{Name: key.Name, Namespace: key.Namespace}))
	_, err := s.reconciler.Reconcile(s.ctx, req)
	require.True(t, apierrors.IsNotFound(err), "%v", err)
	require.Empty(t, s.publisher.publishedEvents)
	saved, err := annotations.NewManager(s.k8sClient).GetMatches(s.ctx, firstNode)
	require.NoError(t, err)
	require.Contains(t, saved, jobKey)
}

func TestReconciler_FirstOverflow_RequiresIntentAndSurvivesRestart(t *testing.T) {
	s, _ := setupJobHook(t)
	key := createRecovery(t, s)
	job, req, node := firstAssociation(t, s)
	saturate(t, s, firstNode)
	require.NoError(t, s.k8sClient.Delete(s.ctx, &v1.ConfigMap{Name: key.Name, Namespace: key.Namespace}))
	_, err := s.reconciler.Reconcile(s.ctx, req)
	require.True(t, apierrors.IsNotFound(err), "%v", err)
	require.Empty(t, s.publisher.publishedEvents)

	require.NoError(t, s.k8sClient.Create(s.ctx, &v1.ConfigMap{Name: key.Name, Namespace: key.Namespace}))
	_, err = s.reconciler.Reconcile(s.ctx, req)
	require.True(t, apierrors.IsInvalid(err), "%v", err)
	require.Len(t, s.publisher.publishedEvents, 1)
	require.False(t, s.publisher.publishedEvents[0].isHealthy)
	require.Contains(t, recoveryData(t, s, key)["pending.json"], string(node.UID))
	require.NoError(t, s.k8sClient.Delete(s.ctx, job))
	restoreRecovery(t, s, key)
	_, err = s.reconciler.Reconcile(s.ctx, req)
	require.NoError(t, err)
	require.Len(t, s.publisher.publishedEvents, 1)
	require.True(t, s.publisher.publishedEvents[0].isHealthy)
	require.Equal(t, string(node.UID), s.publisher.publishedEvents[0].resourceInfo.TargetNodeUID)
	require.Empty(t, recoveryData(t, s, key))
}

func TestReconciler_DeletedNodeOverflow_RemovesIntentWithoutClear(t *testing.T) {
	s := setupTest(t)
	original := createNode(t, s, firstNode, v1.ConditionFalse)
	key := client.ObjectKey{Name: "monitor-recovery", Namespace: "default"}
	require.NoError(t, s.k8sClient.Create(s.ctx, &v1.ConfigMap{Name: key.Name, Namespace: key.Namespace}))
	mgr := annotations.NewManager(s.k8sClient)
	require.NoError(t, mgr.SetRecoveryConfigMap(key))
	s.reconciler = controller.NewResourceReconciler(s.k8sClient, s.evaluator, s.publisher, mgr,
		[]config.Policy{defaultNodeNotReadyPolicy()}, v1.SchemeGroupVersion.WithKind("Node"))
	saturate(t, s, firstNode)
	_, err := s.reconciler.Reconcile(s.ctx, ctrl.Request{Name: firstNode})
	require.True(t, apierrors.IsInvalid(err), "%v", err)
	require.Contains(t, recoveryData(t, s, key)["pending.json"], string(original.UID))
	require.NoError(t, s.k8sClient.Delete(s.ctx, original))
	reconcileNode(t, s, firstNode)
	require.Empty(t, recoveryData(t, s, key))
	require.Len(t, s.publisher.publishedEvents, 1)
	require.False(t, s.publisher.publishedEvents[0].isHealthy)
}

func TestReconciler_RestoredCurrentMatch_OldOverflowCannotHideClear(t *testing.T) {
	s, _ := setupJobHook(t)
	key := createRecovery(t, s)
	job, req, node := firstAssociation(t, s)
	_, err := s.reconciler.Reconcile(s.ctx, req)
	require.NoError(t, err)
	cm := new(v1.ConfigMap)
	require.NoError(t, s.k8sClient.Get(s.ctx, key, cm))
	damaged := fmt.Sprintf(`{%q:{%q:"earlier-uid"},"unrelated":false}`, jobKey, firstNode)
	cm.Data = map[string]string{"pending.json": damaged}
	require.NoError(t, s.k8sClient.Update(s.ctx, cm))
	restoreRecovery(t, s, key)
	require.Equal(t, damaged, recoveryData(t, s, key)["pending.json"])
	_, err = s.reconciler.Reconcile(s.ctx, req)
	require.NoError(t, err)
	require.Empty(t, s.publisher.publishedEvents, "the current match must not need replay")

	cm.Data = map[string]string{"pending.json": fmt.Sprintf(`{%q:{%q:"earlier-uid"}}`, jobKey, firstNode)}
	require.NoError(t, s.k8sClient.Update(s.ctx, cm))
	require.NoError(t, s.k8sClient.Delete(s.ctx, job))
	restoreRecovery(t, s, key)
	_, err = s.reconciler.Reconcile(s.ctx, req)
	require.NoError(t, err)
	require.Len(t, s.publisher.publishedEvents, 1)
	require.True(t, s.publisher.publishedEvents[0].isHealthy)
	require.Equal(t, string(node.UID), s.publisher.publishedEvents[0].resourceInfo.TargetNodeUID)
	require.Empty(t, recoveryData(t, s, key))
}
