// Copyright (c) 2025, NVIDIA CORPORATION.  All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package cacheconfig

import (
	"reflect"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/nvidia/nvsentinel/janitor/pkg/config"
	"github.com/nvidia/nvsentinel/janitor/pkg/gpuservices"
)

var resetJobTemplate = &batchv1.JobTemplateSpec{Namespace: "nvsentinel"}

func TestBuild_GPUResetEnabled_ScopesJobCacheToResetJobNamespace(t *testing.T) {
	options, err := Build(&config.Config{
		GPUReset: config.GPUResetControllerConfig{
			Enabled:             true,
			ResolvedJobTemplate: resetJobTemplate,
			ServiceManager:      gpuservices.Manager{Name: "gpu-operator"},
		},
	})
	require.NoError(t, err)

	jobCache := cacheForObject(t, options, &batchv1.Job{})
	assert.Equal(t, map[string]cache.Config{"nvsentinel": {}}, jobCache.Namespaces)
}

func TestBuild_GPUResetEnabledWithoutJobNamespace_ReturnsError(t *testing.T) {
	for _, jobTemplate := range []*batchv1.JobTemplateSpec{nil, {}} {
		_, err := Build(&config.Config{
			GPUReset: config.GPUResetControllerConfig{
				Enabled:             true,
				ResolvedJobTemplate: jobTemplate,
				ServiceManager:      gpuservices.Manager{Name: "gpu-operator"},
			},
		})
		require.ErrorContains(t, err, "Job template has no namespace")
	}
}

func TestBuild_GPUResetEnabled_ScopesPodCache(t *testing.T) {
	options, err := Build(&config.Config{
		GPUReset: config.GPUResetControllerConfig{
			Enabled:             true,
			ResolvedJobTemplate: resetJobTemplate,
			ServiceManager: gpuservices.Manager{
				Name: "gpu-operator",
			},
		},
	})
	require.NoError(t, err)

	nodeCache := cacheForObject(t, options, &corev1.Node{})
	assert.NotNil(t, nodeCache.Transform)

	podCache := cacheForObject(t, options, &corev1.Pod{})
	require.Contains(t, podCache.Namespaces, "gpu-operator")
	assert.Equal(
		t,
		"app in (gpu-feature-discovery,nvidia-dcgm,nvidia-dcgm-dra,nvidia-dcgm-exporter,"+
			"nvidia-dcgm-exporter-dra,nvidia-device-plugin-daemonset)",
		podCache.Namespaces["gpu-operator"].LabelSelector.String(),
	)
	assert.NotNil(t, podCache.Transform)
}

func TestBuild_ServiceManagerNamespace_ScopesPodCache(t *testing.T) {
	options, err := Build(&config.Config{
		GPUReset: config.GPUResetControllerConfig{
			Enabled:             true,
			ResolvedJobTemplate: resetJobTemplate,
			ServiceManager: gpuservices.Manager{
				Name:      "gpu-operator",
				Namespace: "nvidia-gpu-operator",
			},
		},
	})
	require.NoError(t, err)

	podCache := cacheForObject(t, options, &corev1.Pod{})
	assert.Len(t, podCache.Namespaces, 1)
	require.Contains(t, podCache.Namespaces, "nvidia-gpu-operator")
}

func TestBuild_RegistryManagers_PodCacheKeepsEveryAppPod(t *testing.T) {
	for name, spec := range gpuservices.Registry {
		t.Run(name, func(t *testing.T) {
			options, err := Build(&config.Config{
				GPUReset: config.GPUResetControllerConfig{
					Enabled:             true,
					ResolvedJobTemplate: resetJobTemplate,
					ServiceManager:      gpuservices.Manager{Name: name},
				},
			})
			require.NoError(t, err)

			podCache := cacheForObject(t, options, &corev1.Pod{})
			require.Contains(t, podCache.Namespaces, spec.Namespace)

			selector := podCache.Namespaces[spec.Namespace].LabelSelector

			for _, app := range spec.Apps {
				podLabels := labels.Merge(spec.ManagerSelector, app.AppSelector)
				assert.True(t, selector.Matches(labels.Set(podLabels)), "cache must keep pods of app %v", app.AppSelector)
			}

			assert.False(t, selector.Matches(labels.Set{"app": "unrelated"}), "cache must drop unrelated pods")
		})
	}
}

func TestBuild_CustomServiceManager_PodCacheSelector(t *testing.T) {
	testCases := []struct {
		name             string
		spec             gpuservices.ManagerSpec
		expectedSelector string
	}{
		{
			name: "manager selector and shared app key",
			spec: gpuservices.ManagerSpec{
				ManagerSelector: map[string]string{"app.kubernetes.io/managed-by": "tilt"},
				Namespace:       "gpu-operator",
				Apps: []gpuservices.AppSpec{
					{AppSelector: map[string]string{"app": "nvidia-dcgm"}, NodeLabel: "nvidia.com/gpu.deploy.dcgm"},
				},
			},
			expectedSelector: "app in (nvidia-dcgm),app.kubernetes.io/managed-by=tilt",
		},
		{
			name: "app selectors with different keys keep the manager selector only",
			spec: gpuservices.ManagerSpec{
				ManagerSelector: map[string]string{"app.kubernetes.io/managed-by": "custom"},
				Namespace:       "custom-ns",
				Apps: []gpuservices.AppSpec{
					{AppSelector: map[string]string{"app": "one"}, NodeLabel: "custom.com/one"},
					{AppSelector: map[string]string{"name": "two"}, NodeLabel: "custom.com/two"},
				},
			},
			expectedSelector: "app.kubernetes.io/managed-by=custom",
		},
		{
			name: "every key of one app selector is shared",
			spec: gpuservices.ManagerSpec{
				ManagerSelector: map[string]string{"app.kubernetes.io/managed-by": "custom"},
				Namespace:       "custom-ns",
				Apps: []gpuservices.AppSpec{
					{AppSelector: map[string]string{"app": "one", "tier": "gpu"}, NodeLabel: "custom.com/one"},
				},
			},
			expectedSelector: "app in (one),app.kubernetes.io/managed-by=custom,tier in (gpu)",
		},
		{
			name: "only keys that every app selector uses are shared",
			spec: gpuservices.ManagerSpec{
				Namespace: "custom-ns",
				Apps: []gpuservices.AppSpec{
					{AppSelector: map[string]string{"app": "one", "tier": "gpu"}, NodeLabel: "custom.com/one"},
					{AppSelector: map[string]string{"app": "two"}, NodeLabel: "custom.com/two"},
				},
			},
			expectedSelector: "app in (one,two)",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			options, err := Build(&config.Config{
				GPUReset: config.GPUResetControllerConfig{
					Enabled:             true,
					ResolvedJobTemplate: resetJobTemplate,
					ServiceManager:      gpuservices.Manager{Name: "custom", Spec: tc.spec},
				},
			})
			require.NoError(t, err)

			podCache := cacheForObject(t, options, &corev1.Pod{})
			require.Contains(t, podCache.Namespaces, tc.spec.Namespace)
			assert.Equal(t, tc.expectedSelector, podCache.Namespaces[tc.spec.Namespace].LabelSelector.String())
		})
	}
}

func TestBuild_GPUResetDisabled_DoesNotConfigurePodOrJobCache(t *testing.T) {
	options, err := Build(&config.Config{})
	require.NoError(t, err)

	_ = cacheForObject(t, options, &corev1.Node{})
	assert.Len(t, options.ByObject, 1)
}

func TestBuild_UnknownServiceManager_ReturnsError(t *testing.T) {
	_, err := Build(&config.Config{
		GPUReset: config.GPUResetControllerConfig{
			Enabled:             true,
			ResolvedJobTemplate: resetJobTemplate,
			ServiceManager: gpuservices.Manager{
				Name: "unknown",
			},
		},
	})
	require.ErrorContains(t, err, "resolve GPU service manager for Pod cache")
}

func TestTransformNodeForCache_RetainsJanitorFieldsOnly(t *testing.T) {
	transitionTime := metav1.NewTime(time.Unix(123, 0))
	node := &corev1.Node{
		Kind: "Node", APIVersion: "v1",
		Name:            "node-a",
		UID:             types.UID("node-uid"),
		ResourceVersion: "node-rv",
		Labels:          map[string]string{"retain": "label"},
		Annotations:     map[string]string{"drop": "annotation", "quarantineHealthEvent": `[{"nodeName":"node-a"}]`},
		Spec: corev1.NodeSpec{
			ProviderID:    "drop-provider",
			Unschedulable: true,
			Taints: []corev1.Taint{{
				Key:    "retain",
				Value:  "taint",
				Effect: corev1.TaintEffectNoSchedule,
			}},
		},
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{
				{
					Type:               corev1.NodeReady,
					Status:             corev1.ConditionTrue,
					LastTransitionTime: transitionTime,
					Reason:             "drop-reason",
				},
				{
					Type:   corev1.NodeMemoryPressure,
					Status: corev1.ConditionFalse,
				},
			},
			Images: []corev1.ContainerImage{{Names: []string{"drop-image"}}},
		},
	}

	transformed, err := transformNodeForCache(node)
	require.NoError(t, err)
	assert.Same(t, node, transformed)
	assert.Equal(t, &corev1.Node{
		Name:            "node-a",
		UID:             types.UID("node-uid"),
		ResourceVersion: "node-rv",
		Labels:          map[string]string{"retain": "label"},
		Annotations:     map[string]string{"quarantineHealthEvent": `[{"nodeName":"node-a"}]`},
		Spec: corev1.NodeSpec{
			Unschedulable: true,
			Taints: []corev1.Taint{{
				Key:    "retain",
				Value:  "taint",
				Effect: corev1.TaintEffectNoSchedule,
			}},
		},
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{{
				Type:   corev1.NodeReady,
				Status: corev1.ConditionTrue,
			}},
		},
	}, transformed)
}

func TestTransformPodForCache_RetainsJanitorFieldsOnly(t *testing.T) {
	pod := &corev1.Pod{
		Kind: "Pod", APIVersion: "v1",
		Name:            "device-plugin",
		Namespace:       "gpu-operator",
		UID:             types.UID("pod-uid"),
		ResourceVersion: "pod-rv",
		Labels:          map[string]string{"app": "device-plugin"},
		Annotations:     map[string]string{"drop": "annotation"},
		Spec: corev1.PodSpec{
			NodeName: "node-a",
			Containers: []corev1.Container{{
				Name:  "drop-container",
				Image: "drop-image",
			}},
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			PodIP: "192.0.2.1",
			Conditions: []corev1.PodCondition{
				{
					Type:    corev1.PodReady,
					Status:  corev1.ConditionTrue,
					Reason:  "drop-reason",
					Message: "drop-message",
				},
				{
					Type:   corev1.PodInitialized,
					Status: corev1.ConditionTrue,
				},
			},
		},
	}

	transformed, err := transformPodForCache(pod)
	require.NoError(t, err)
	assert.Same(t, pod, transformed)
	assert.Equal(t, &corev1.Pod{
		Name:            "device-plugin",
		Namespace:       "gpu-operator",
		UID:             types.UID("pod-uid"),
		ResourceVersion: "pod-rv",
		Labels:          map[string]string{"app": "device-plugin"},
		Spec:            corev1.PodSpec{NodeName: "node-a"},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			Conditions: []corev1.PodCondition{{
				Type:   corev1.PodReady,
				Status: corev1.ConditionTrue,
			}},
		},
	}, transformed)
}

func cacheForObject(
	t *testing.T,
	options cache.Options,
	object client.Object,
) cache.ByObject {
	t.Helper()

	objectType := reflect.TypeOf(object)
	for configuredObject, byObject := range options.ByObject {
		if reflect.TypeOf(configuredObject) == objectType {
			return byObject
		}
	}

	t.Fatalf("cache options do not include %T", object)

	return cache.ByObject{}
}

func TestNodeOutOfService(t *testing.T) {
	quarantined := func(value string) *corev1.Node {
		// The literal key, so that a change of the fault-quarantine key fails this test.
		return &corev1.Node{Annotations: map[string]string{"quarantineHealthEvent": value}}
	}

	assert.False(t, NodeOutOfService(&corev1.Node{}))
	assert.True(t, NodeOutOfService(&corev1.Node{Spec: corev1.NodeSpec{Unschedulable: true}}))
	assert.True(t, NodeOutOfService(quarantined(`[{"nodeName":"node-a"}]`)))
	assert.False(t, NodeOutOfService(quarantined("")))
	assert.False(t, NodeOutOfService(quarantined("[]")))
	assert.False(t, NodeOutOfService(&corev1.Node{
		Annotations: map[string]string{"quarantineHealthEventIsCordoned": "true"},
	}))
}

func TestTransformNodeForCache_KeepsNoAnnotationsWithoutQuarantine(t *testing.T) {
	node := &corev1.Node{Name: "node-a", Annotations: map[string]string{"drop": "annotation"}}

	transformed, err := transformNodeForCache(node)
	require.NoError(t, err)
	assert.Nil(t, transformed.(*corev1.Node).Annotations)
	assert.False(t, NodeOutOfService(transformed.(*corev1.Node)))
}
