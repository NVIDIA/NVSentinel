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

package informer

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"

	annotationutil "github.com/nvidia/nvsentinel/commons/pkg/annotation"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/common"
)

func newValidationHoldFixture(t *testing.T, name string) (*FaultQuarantineClient, *corev1.Node, *unstructured.Unstructured) {
	t.Helper()
	ctx := t.Context()
	createTestNode(ctx, t, name, map[string]string{
		common.QuarantineHealthEventAnnotationKey: "active-fault",
		annotationutil.ValidationSessionKey:       `[{"name":"older","tests":["basic"],"failed":true}]`,
	}, nil, []corev1.Taint{{Key: "fault", Effect: corev1.TaintEffectNoSchedule}}, true)
	t.Cleanup(func() {
		_ = testClient.CoreV1().Nodes().Delete(context.Background(), name, metav1.DeleteOptions{})
	})
	node, err := testClient.CoreV1().Nodes().Get(ctx, name, metav1.GetOptions{})
	require.NoError(t, err)
	request := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "nvsentinel.nvidia.com/v1alpha1", "kind": "ValidationRequest",
		"metadata": map[string]interface{}{"name": name + "-validation"},
		"spec": map[string]interface{}{
			"nodes": []interface{}{map[string]interface{}{"name": name}}, "tests": []interface{}{"basic"},
		},
	}}
	request.SetOwnerReferences([]metav1.OwnerReference{{APIVersion: "v1", Kind: "Node", Name: name, UID: node.UID}})
	return &FaultQuarantineClient{Clientset: testClient}, node, request
}

// TestRegisterValidationRequestHold_Retry_PreservesQuarantineAndOtherHolds checks the handoff before quarantine cleanup.
func TestRegisterValidationRequestHold_Retry_PreservesQuarantineAndOtherHolds(t *testing.T) {
	client, node, request := newValidationHoldFixture(t, "handoff-retry")
	ctx := t.Context()
	require.NoError(t, client.registerValidationRequestHold(ctx, request, request))
	updated, err := testClient.CoreV1().Nodes().Get(ctx, node.Name, metav1.GetOptions{})
	require.NoError(t, err)
	entries, err := annotationutil.ParseValidationSession(updated.Annotations[annotationutil.ValidationSessionKey])
	require.NoError(t, err)
	require.Equal(t, []annotationutil.ValidationSessionEntry{
		{Name: "older", Tests: []string{"basic"}, Failed: true},
		{Name: request.GetName(), Tests: []string{"basic"}},
	}, entries)
	require.Equal(t, node.Annotations[common.QuarantineHealthEventAnnotationKey], updated.Annotations[common.QuarantineHealthEventAnnotationKey])
	require.Equal(t, node.Spec, updated.Spec)
	require.NoError(t, client.registerValidationRequestHold(ctx, request, request))
	again, err := testClient.CoreV1().Nodes().Get(ctx, node.Name, metav1.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, updated.ResourceVersion, again.ResourceVersion, "retry must not rewrite an existing hold")
}

// TestRegisterValidationRequestHold_InvalidHandoff_PreservesQuarantine checks fail-closed behavior.
func TestRegisterValidationRequestHold_InvalidHandoff_PreservesQuarantine(t *testing.T) {
	for _, scenario := range []string{"malformed-session", "replaced-node", "different-owner", "different-target", "Succeeded", "Failed", "deleting"} {
		t.Run(scenario, func(t *testing.T) {
			client, node, requested := newValidationHoldFixture(t, "handoff-invalid-"+strings.ToLower(scenario))
			actual := requested.DeepCopy()
			switch scenario {
			case "malformed-session":
				node.Annotations[annotationutil.ValidationSessionKey] = "{"
				var err error
				node, err = testClient.CoreV1().Nodes().Update(t.Context(), node, metav1.UpdateOptions{})
				require.NoError(t, err)
			case "replaced-node":
				owners := requested.GetOwnerReferences()
				owners[0].UID = "previous-node-uid"
				requested.SetOwnerReferences(owners)
				actual.SetOwnerReferences(owners)
			case "different-owner":
				owners := actual.GetOwnerReferences()
				owners[0].UID = "other-node-uid"
				actual.SetOwnerReferences(owners)
			case "different-target":
				require.NoError(t, unstructured.SetNestedSlice(actual.Object, []interface{}{map[string]interface{}{"name": "other-node"}}, "spec", "nodes"))
			case "Succeeded", "Failed":
				require.NoError(t, unstructured.SetNestedField(actual.Object, scenario, "status", "phase"))
			case "deleting":
				now := metav1.Now()
				actual.SetDeletionTimestamp(&now)
			}
			require.Error(t, client.registerValidationRequestHold(t.Context(), requested, actual))
			updated, err := testClient.CoreV1().Nodes().Get(t.Context(), node.Name, metav1.GetOptions{})
			require.NoError(t, err)
			require.Equal(t, node.ResourceVersion, updated.ResourceVersion)
			require.Equal(t, node.Annotations, updated.Annotations)
			require.Equal(t, node.Spec, updated.Spec)
		})
	}
}

// TestRegisterNodeValidationHold_Conflict_RereadsAndPreservesConcurrentHolds checks a real API conflict.
func TestRegisterNodeValidationHold_Conflict_RereadsAndPreservesConcurrentHolds(t *testing.T) {
	client, node, request := newValidationHoldFixture(t, "handoff-conflict")
	ctx := t.Context()
	cfg := rest.CopyConfig(testConfig)
	var once sync.Once
	var injectErr error
	var conflicts atomic.Int32
	cfg.Wrap(func(delegate http.RoundTripper) http.RoundTripper {
		return roundTripperFunc(func(req *http.Request) (*http.Response, error) {
			if req.Method == http.MethodPut {
				once.Do(func() {
					latest, err := testClient.CoreV1().Nodes().Get(ctx, node.Name, metav1.GetOptions{})
					if err != nil {
						injectErr = err
						return
					}
					latest.Annotations[annotationutil.ValidationSessionKey], err = annotationutil.EnsureValidationSessionEntry(
						latest.Annotations[annotationutil.ValidationSessionKey], annotationutil.ValidationSessionEntry{Name: "concurrent"})
					if err != nil {
						injectErr = err
						return
					}
					_, injectErr = testClient.CoreV1().Nodes().Update(ctx, latest, metav1.UpdateOptions{})
				})
				if injectErr != nil {
					return nil, injectErr
				}
			}
			response, err := delegate.RoundTrip(req)
			if response != nil && response.StatusCode == http.StatusConflict {
				conflicts.Add(1)
			}
			return response, err
		})
	})
	var err error
	client.Clientset, err = kubernetes.NewForConfig(cfg)
	require.NoError(t, err)
	require.NoError(t, client.registerValidationRequestHold(ctx, request, request))
	require.Positive(t, conflicts.Load())
	updated, err := testClient.CoreV1().Nodes().Get(ctx, node.Name, metav1.GetOptions{})
	require.NoError(t, err)
	entries, err := annotationutil.ParseValidationSession(updated.Annotations[annotationutil.ValidationSessionKey])
	require.NoError(t, err)
	require.Len(t, entries, 3)
	require.Equal(t, "older", entries[0].Name)
	require.Equal(t, "concurrent", entries[1].Name)
	require.Equal(t, request.GetName(), entries[2].Name)
	require.True(t, updated.Spec.Unschedulable)
}

// TestRegisterNodeValidationHold_WriteFailure_PreservesQuarantine checks that a failed registration cannot release gates.
func TestRegisterNodeValidationHold_WriteFailure_PreservesQuarantine(t *testing.T) {
	client, node, request := newValidationHoldFixture(t, "handoff-write-failure")
	injected := errors.New("injected registration write failure")
	cfg := rest.CopyConfig(testConfig)
	cfg.Wrap(func(delegate http.RoundTripper) http.RoundTripper {
		return roundTripperFunc(func(req *http.Request) (*http.Response, error) {
			if req.Method == http.MethodPut {
				return nil, injected
			}
			return delegate.RoundTrip(req)
		})
	})
	var err error
	client.Clientset, err = kubernetes.NewForConfig(cfg)
	require.NoError(t, err)
	require.ErrorIs(t, client.registerValidationRequestHold(t.Context(), request, request), injected)
	updated, err := testClient.CoreV1().Nodes().Get(t.Context(), node.Name, metav1.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, node.Annotations, updated.Annotations)
	require.Equal(t, node.Spec, updated.Spec)
}
