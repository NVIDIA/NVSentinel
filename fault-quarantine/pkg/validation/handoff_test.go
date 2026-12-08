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

package validation

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	annotationutil "github.com/nvidia/nvsentinel/commons/pkg/annotation"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/common"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/informer"
)

var (
	testClient *kubernetes.Clientset
	testEnv    *envtest.Environment
	testConfig *rest.Config
)

func TestMain(m *testing.M) {
	var err error

	testEnv = &envtest.Environment{
		CRDDirectoryPaths:     []string{"../../../distros/kubernetes/nvsentinel/charts/lifecycle-manager/crds"},
		ErrorIfCRDPathMissing: true,
	}

	testConfig, err = testEnv.Start()
	if err != nil {
		log.Fatalf("Failed to start test environment: %v", err)
	}

	testClient, err = kubernetes.NewForConfig(testConfig)
	if err != nil {
		log.Fatalf("Failed to create kubernetes client: %v", err)
	}

	exitCode := m.Run()

	if err := testEnv.Stop(); err != nil {
		log.Fatalf("Failed to stop test environment: %v", err)
	}
	os.Exit(exitCode)
}

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (fn roundTripperFunc) RoundTrip(request *http.Request) (*http.Response, error) {
	return fn(request)
}

func validationRequestTestGVR() schema.GroupVersionResource {
	return schema.GroupVersionResource{
		Group: "nvsentinel.nvidia.com", Version: "v1alpha1", Resource: "validationrequests",
	}
}

func TestCreateValidationRequestHandoff_RejectedCreate(t *testing.T) {
	client, _, request := newValidationHoldFixture(t, "handoff-reject-before-anchor")
	request.SetUID("")
	request.SetResourceVersion("")
	request.SetName("NOT A VALID NAME")
	guard, persisted, err := client.createValidationRequestHandoff(t.Context(), validationRequestTestGVR(), request)
	require.False(t, persisted)
	require.Nil(t, guard)
	require.ErrorIs(t, err, common.ErrValidationRequestNotPersisted)
}

func newValidationHoldFixture(t *testing.T, name string) (*ValidationClient, *corev1.Node, *unstructured.Unstructured) {
	t.Helper()
	ctx := t.Context()
	_, err := testClient.CoreV1().Nodes().Create(ctx, &corev1.Node{Name: name, Annotations: map[string]string{
		common.QuarantineHealthEventAnnotationKey: "active-fault",
		annotationutil.ValidationSessionKey:       `[{"name":"older","tests":["basic"],"failed":true}]`,
	}, Spec: corev1.NodeSpec{Unschedulable: true, Taints: []corev1.Taint{{Key: "fault", Effect: corev1.TaintEffectNoSchedule}}}}, metav1.CreateOptions{})
	require.NoError(t, err)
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
	dynamicClient, err := dynamic.NewForConfig(testConfig)
	require.NoError(t, err)
	gvr := schema.GroupVersionResource{
		Group: "nvsentinel.nvidia.com", Version: "v1alpha1", Resource: "validationrequests",
	}
	request, err = dynamicClient.Resource(gvr).Create(ctx, request, metav1.CreateOptions{})
	require.NoError(t, err)
	persistedName := request.GetName()
	t.Cleanup(func() {
		err := dynamicClient.Resource(gvr).Delete(context.Background(), persistedName, metav1.DeleteOptions{})
		if !apierrors.IsNotFound(err) {
			require.NoError(t, err)
		}
	})
	return &ValidationClient{k8sClient: &informer.FaultQuarantineClient{Clientset: testClient, DynamicClient: dynamicClient}}, node, request
}

// TestCheckValidationRequestHandoff_Retry_PreservesQuarantineAndOtherHolds checks the handoff before quarantine cleanup.
func TestCheckValidationRequestHandoff_Retry_PreservesQuarantineAndOtherHolds(t *testing.T) {
	client, node, request := newValidationHoldFixture(t, "handoff-retry")
	ctx := t.Context()
	require.ErrorContains(t, client.checkValidationRequestHandoff(ctx, request, request), "not registered")
	value, err := annotationutil.EnsureValidationSessionEntry(node.Annotations[annotationutil.ValidationSessionKey],
		annotationutil.ValidationSessionEntry{Name: request.GetName(), Tests: []string{"basic"}})
	require.NoError(t, err)
	node.Annotations[annotationutil.ValidationSessionKey] = value
	node, err = testClient.CoreV1().Nodes().Update(ctx, node, metav1.UpdateOptions{})
	require.NoError(t, err)
	require.NoError(t, client.checkValidationRequestHandoff(ctx, request, request))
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
	require.NoError(t, client.checkValidationRequestHandoff(ctx, request, request))
	again, err := testClient.CoreV1().Nodes().Get(ctx, node.Name, metav1.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, updated.ResourceVersion, again.ResourceVersion, "retry must not rewrite an existing hold")
}

// TestCheckValidationRequestHandoff_InvalidHandoff_PreservesQuarantine checks fail-closed behavior.
func TestCheckValidationRequestHandoff_InvalidHandoff_PreservesQuarantine(t *testing.T) {
	for _, scenario := range []string{"malformed-session", "replaced-node", "different-owner", "different-target", "Failed", "deleting"} {
		t.Run(scenario, func(t *testing.T) {
			client, node, requested := newValidationHoldFixture(t, "handoff-invalid-"+strings.ToLower(scenario))
			value, err := annotationutil.EnsureValidationSessionEntry(node.Annotations[annotationutil.ValidationSessionKey],
				annotationutil.ValidationSessionEntry{Name: requested.GetName(), Tests: []string{"basic"}})
			require.NoError(t, err)
			node.Annotations[annotationutil.ValidationSessionKey] = value
			node, err = testClient.CoreV1().Nodes().Update(t.Context(), node, metav1.UpdateOptions{})
			require.NoError(t, err)
			require.NoError(t, client.checkValidationRequestHandoff(t.Context(), requested, requested))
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
			case "Failed":
				require.NoError(t, unstructured.SetNestedField(actual.Object, scenario, "status", "phase"))
				actual, err = client.k8sClient.DynamicClient.Resource(validationRequestTestGVR()).UpdateStatus(
					t.Context(), actual, metav1.UpdateOptions{})
				require.NoError(t, err)
			case "deleting":
				actual.SetFinalizers([]string{"test.nvsentinel.nvidia.com/hold"})
				actual, err = client.k8sClient.DynamicClient.Resource(validationRequestTestGVR()).Update(
					t.Context(), actual, metav1.UpdateOptions{})
				require.NoError(t, err)
				require.NoError(t, client.k8sClient.DynamicClient.Resource(validationRequestTestGVR()).Delete(
					t.Context(), actual.GetName(), metav1.DeleteOptions{}))
				actual, err = client.k8sClient.DynamicClient.Resource(validationRequestTestGVR()).Get(
					t.Context(), actual.GetName(), metav1.GetOptions{})
				require.NoError(t, err)
				t.Cleanup(func() {
					actual.SetFinalizers(nil)
					_, updateErr := client.k8sClient.DynamicClient.Resource(validationRequestTestGVR()).Update(
						context.Background(), actual, metav1.UpdateOptions{})
					require.NoError(t, updateErr)
				})
			}
			err = client.checkValidationRequestHandoff(t.Context(), requested, actual)
			require.Error(t, err)
			if scenario == "Failed" {
				require.ErrorContains(t, err, "already Failed")
			}
			if scenario == "deleting" {
				require.ErrorContains(t, err, "being deleted")
			}
			updated, err := testClient.CoreV1().Nodes().Get(t.Context(), node.Name, metav1.GetOptions{})
			require.NoError(t, err)
			require.Equal(t, node.ResourceVersion, updated.ResourceVersion)
			require.Equal(t, node.Annotations, updated.Annotations)
			require.Equal(t, node.Spec, updated.Spec)
		})
	}
}

// TestCheckValidationRequestHandoff_DeletedOrReplaced_NeverWritesOrphan checks request lifetime races.
func TestCheckValidationRequestHandoff_DeletedOrReplaced_NeverWritesOrphan(t *testing.T) {
	for _, scenario := range []string{"deleted", "replaced", "failed"} {
		t.Run(scenario, func(t *testing.T) {
			client, node, request := newValidationHoldFixture(t, "handoff-race-"+scenario)
			original := node.DeepCopy()
			node.Annotations[annotationutil.ValidationSessionKey], _ = annotationutil.EnsureValidationSessionEntry(
				node.Annotations[annotationutil.ValidationSessionKey],
				annotationutil.ValidationSessionEntry{Name: request.GetName(), Tests: []string{"basic"}})
			node, err := testClient.CoreV1().Nodes().Update(t.Context(), node, metav1.UpdateOptions{})
			require.NoError(t, err)
			cfg := rest.CopyConfig(testConfig)
			var once sync.Once
			cfg.Wrap(func(delegate http.RoundTripper) http.RoundTripper {
				return roundTripperFunc(func(req *http.Request) (*http.Response, error) {
					response, err := delegate.RoundTrip(req)
					if req.Method == http.MethodGet && strings.Contains(req.URL.Path, "/nodes/") {
						once.Do(func() {
							gvr := schema.GroupVersionResource{
								Group: "nvsentinel.nvidia.com", Version: "v1alpha1", Resource: "validationrequests",
							}
							resource := client.k8sClient.DynamicClient.Resource(gvr)
							if scenario == "failed" {
								updated := request.DeepCopy()
								require.NoError(t, unstructured.SetNestedField(updated.Object, "Failed", "status", "phase"))
								_, err := resource.UpdateStatus(t.Context(), updated, metav1.UpdateOptions{})
								require.NoError(t, err)
								return
							}
							require.NoError(t, resource.Delete(t.Context(), request.GetName(), metav1.DeleteOptions{}))
							node.Annotations = original.Annotations
							node, err = testClient.CoreV1().Nodes().Update(t.Context(), node, metav1.UpdateOptions{})
							require.NoError(t, err)
							if scenario == "replaced" {
								replacement := request.DeepCopy()
								replacement.SetUID("")
								replacement.SetResourceVersion("")
								_, err := resource.Create(t.Context(), replacement, metav1.CreateOptions{})
								require.NoError(t, err)
							}
						})
					}
					return response, err
				})
			})
			client.k8sClient.Clientset, err = kubernetes.NewForConfig(cfg)
			require.NoError(t, err)
			require.NoError(t, client.checkValidationRequestHandoff(t.Context(), request, request))
			require.Error(t, client.validationCleanupGuard(request)(t.Context(), node))
			actual, err := testClient.CoreV1().Nodes().Get(t.Context(), node.Name, metav1.GetOptions{})
			require.NoError(t, err)
			require.Equal(t, node, actual, "FQ must not recreate a hold or alter quarantine")
		})
	}
}

// TestCheckValidationRequestHandoff_ReadFailure_PreservesQuarantine checks that a failed registration cannot release gates.
func TestCheckValidationRequestHandoff_ReadFailure_PreservesQuarantine(t *testing.T) {
	client, node, request := newValidationHoldFixture(t, "handoff-write-failure")
	injected := errors.New("injected registration write failure")
	cfg := rest.CopyConfig(testConfig)
	cfg.Wrap(func(delegate http.RoundTripper) http.RoundTripper {
		return roundTripperFunc(func(req *http.Request) (*http.Response, error) {
			if req.Method == http.MethodGet {
				return nil, injected
			}
			return delegate.RoundTrip(req)
		})
	})
	var err error
	client.k8sClient.Clientset, err = kubernetes.NewForConfig(cfg)
	require.NoError(t, err)
	require.ErrorIs(t, client.checkValidationRequestHandoff(t.Context(), request, request), injected)
	updated, err := testClient.CoreV1().Nodes().Get(t.Context(), node.Name, metav1.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, node.Annotations, updated.Annotations)
	require.Equal(t, node.Spec, updated.Spec)
}

// TestCreateValidationRequestResource_SucceededRetry_PreservesNode checks the real AlreadyExists retry path.
func TestCreateValidationRequestResource_SucceededRetry_PreservesNode(t *testing.T) {
	client, node, requested := newValidationHoldFixture(t, "handoff-succeeded")
	dynamicClient, err := dynamic.NewForConfig(testConfig)
	require.NoError(t, err)
	client.k8sClient.DynamicClient = dynamicClient
	gvr := schema.GroupVersionResource{
		Group: "nvsentinel.nvidia.com", Version: "v1alpha1", Resource: "validationrequests",
	}
	resource := dynamicClient.Resource(gvr)
	actual, err := resource.Get(t.Context(), requested.GetName(), metav1.GetOptions{})
	require.NoError(t, err)
	requested.SetUID("")
	requested.SetResourceVersion("")
	require.NoError(t, unstructured.SetNestedField(actual.Object, "Succeeded", "status", "phase"))
	_, err = resource.UpdateStatus(t.Context(), actual, metav1.UpdateOptions{})
	require.NoError(t, err)
	for range 2 {
		_, _, err := client.createValidationRequestHandoff(t.Context(), gvr, requested)
		require.NoError(t, err)
	}
	updated, err := testClient.CoreV1().Nodes().Get(t.Context(), node.Name, metav1.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, node, updated, "successful retries must preserve unrelated failed holds, quarantine and gates")
}

// TestCheckValidationRequestHandoff_SucceededMismatch_KeepsQuarantine checks completed-request identity boundaries.
func TestCheckValidationRequestHandoff_SucceededMismatch_KeepsQuarantine(t *testing.T) {
	for _, scenario := range []string{"tests", "node-identity", "missing-owner", "own-hold", "malformed-session"} {
		t.Run(scenario, func(t *testing.T) {
			client, node, requested := newValidationHoldFixture(t, "succeeded-invalid-"+scenario)
			actual := requested.DeepCopy()
			require.NoError(t, unstructured.SetNestedField(actual.Object, "Succeeded", "status", "phase"))
			switch scenario {
			case "tests":
				require.NoError(t, unstructured.SetNestedStringSlice(actual.Object, []string{"other"}, "spec", "tests"))
			case "node-identity":
				owners := actual.GetOwnerReferences()
				owners[0].UID = "old-node"
				actual.SetOwnerReferences(owners)
				requested.SetOwnerReferences(owners)
			case "missing-owner":
				actual.SetOwnerReferences(nil)
				requested.SetOwnerReferences(nil)
			case "own-hold", "malformed-session":
				value := "{"
				if scenario == "own-hold" {
					value = `[{"name":"` + requested.GetName() + `","failed":true}]`
				}
				node.Annotations[annotationutil.ValidationSessionKey] = value
				var err error
				node, err = testClient.CoreV1().Nodes().Update(t.Context(), node, metav1.UpdateOptions{})
				require.NoError(t, err)
			}
			require.Error(t, client.checkValidationRequestHandoff(t.Context(), requested, actual))
			updated, err := testClient.CoreV1().Nodes().Get(t.Context(), node.Name, metav1.GetOptions{})
			require.NoError(t, err)
			require.Equal(t, node, updated)
		})
	}
}

// TestValidationCleanupGuard_DeleteDuringNodeWrite_PreservesQuarantine checks a real conflict after confirmation.
func TestValidationCleanupGuard_DeleteDuringNodeWrite_PreservesQuarantine(t *testing.T) {
	client, node, requested := newValidationHoldFixture(t, "handoff-cleanup-race")
	value, err := annotationutil.EnsureValidationSessionEntry(node.Annotations[annotationutil.ValidationSessionKey],
		annotationutil.ValidationSessionEntry{Name: requested.GetName(), Tests: []string{"basic"}})
	require.NoError(t, err)
	node.Annotations[annotationutil.ValidationSessionKey] = value
	_, err = testClient.CoreV1().Nodes().Update(t.Context(), node, metav1.UpdateOptions{})
	require.NoError(t, err)
	requested.SetUID("")
	requested.SetResourceVersion("")
	gvr := schema.GroupVersionResource{
		Group: "nvsentinel.nvidia.com", Version: "v1alpha1", Resource: "validationrequests",
	}
	guard, _, err := client.createValidationRequestHandoff(t.Context(), gvr, requested)
	require.NoError(t, err)
	cfg := rest.CopyConfig(testConfig)
	var once sync.Once
	var conflicts atomic.Int32
	cfg.Wrap(func(delegate http.RoundTripper) http.RoundTripper {
		return roundTripperFunc(func(req *http.Request) (*http.Response, error) {
			if req.Method == http.MethodPatch {
				once.Do(func() {
					latest, err := testClient.CoreV1().Nodes().Get(t.Context(), node.Name, metav1.GetOptions{})
					require.NoError(t, err)
					latest.Annotations[annotationutil.ValidationSessionKey] =
						`[{"name":"older","tests":["basic"],"failed":true}]`
					_, err = testClient.CoreV1().Nodes().Update(t.Context(), latest, metav1.UpdateOptions{})
					require.NoError(t, err)
					require.NoError(t, client.k8sClient.DynamicClient.Resource(gvr).Delete(
						t.Context(), requested.GetName(), metav1.DeleteOptions{}))
				})
			}
			response, err := delegate.RoundTrip(req)
			if response != nil && response.StatusCode == http.StatusConflict {
				conflicts.Add(1)
			}
			return response, err
		})
	})
	client.k8sClient.Clientset, err = kubernetes.NewForConfig(cfg)
	require.NoError(t, err)
	err = client.k8sClient.UnQuarantineNodeAndRemoveAnnotations(t.Context(), node.Name, nil, false,
		[]string{common.QuarantineHealthEventAnnotationKey}, nil, nil, guard)
	require.ErrorIs(t, err, common.ErrValidationHandoffPending)
	require.Positive(t, conflicts.Load())
	updated, err := testClient.CoreV1().Nodes().Get(t.Context(), node.Name, metav1.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, "active-fault", updated.Annotations[common.QuarantineHealthEventAnnotationKey])
	require.True(t, updated.Spec.Unschedulable)
	require.Equal(t, node.Spec.Taints, updated.Spec.Taints)
	entries, err := annotationutil.ParseValidationSession(updated.Annotations[annotationutil.ValidationSessionKey])
	require.NoError(t, err)
	require.Equal(t, []annotationutil.ValidationSessionEntry{
		{Name: "older", Tests: []string{"basic"}, Failed: true},
	}, entries)
}
