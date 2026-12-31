// Copyright (c) 2025, NVIDIA CORPORATION.  All rights reserved.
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

package remediation

import (
	"context"
	"errors"
	"github.com/google/uuid"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/common"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/config"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/events"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	"os"
	"path/filepath"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"strings"
	"testing"
	"text/template"
	"time"
)

func TestNewRemediationClient(t *testing.T) {
	tests := []struct {
		name        string
		client      client.Client
		dryRun      bool
		wantErr     bool
		templateDir string
	}{
		{
			name:        "file does not exist",
			templateDir: "does-not-exist",
			dryRun:      false,
			wantErr:     true,
		},
		{
			name:        "file does exist",
			templateDir: "templates",
			dryRun:      false,
			wantErr:     false,
		},
		{
			name:        "file does exist & dry-run",
			templateDir: "templates",
			dryRun:      true,
			wantErr:     false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			testConfig := config.TomlConfig{
				Template: config.Template{
					MountPath: tt.templateDir,
				},
				RemediationActions: map[string]config.MaintenanceResource{
					protos.RecommendedAction_RESTART_BM.String(): {
						Namespace:             "dgxc-janitor",
						Version:               "v1alpha1",
						ApiGroup:              "janitor.dgxc.nvidia.com",
						Kind:                  "RebootNode",
						CompleteConditionType: "NodeReady",
						TemplateFileName:      "rebootnode-template.yaml",
					},
					protos.RecommendedAction_COMPONENT_RESET.String(): {
						Namespace:             "dgxc-janitor",
						Version:               "v1alpha1",
						ApiGroup:              "janitor.dgxc.nvidia.com",
						Kind:                  "RebootNode",
						CompleteConditionType: "NodeReady",
						TemplateFileName:      "rebootnode-template.yaml",
					},
				},
			}
			result, err := NewRemediationClient(tt.client, tt.dryRun, testConfig)
			if tt.wantErr {
				assert.Error(t, err)
				assert.Nil(t, result)
			} else {
				assert.NoError(t, err)
				assert.NotNil(t, result)
				if tt.dryRun {
					assert.Equal(t, []string{metav1.DryRunAll}, result.dryRunMode)
				} else {
					assert.Empty(t, result.dryRunMode)
				}
			}
		})
	}
}

func TestNewRemediationClient_MissingTemplateFile_E2E(t *testing.T) {
	// Create a temporary directory for test files

	tempDir := t.TempDir()

	t.Run("MissingTemplateFileName", func(t *testing.T) {
		// Create the template file for RESTART_BM so we can test COMPONENT_RESET missing template
		templateContent := `apiVersion: janitor.dgxc.nvidia.com/v1alpha1
kind: RebootNode
metadata:
  name: test-{{ .HealthEvent.NodeName }}-{{ .HealthEventID }}
spec:
  nodeName: {{ .HealthEvent.NodeName }}
  force: false`

		require.NoError(t, os.WriteFile(filepath.Join(tempDir, "rebootnode-template.yaml"), []byte(templateContent), 0644))

		testConfig := config.TomlConfig{
			Template: config.Template{
				MountPath: tempDir,
			},
			RemediationActions: map[string]config.MaintenanceResource{
				protos.RecommendedAction_RESTART_BM.String(): {
					Namespace:             "dgxc-janitor",
					Version:               "v1alpha1",
					ApiGroup:              "janitor.dgxc.nvidia.com",
					Kind:                  "RebootNode",
					CompleteConditionType: "NodeReady",
					TemplateFileName:      "rebootnode-template.yaml",
				},
				protos.RecommendedAction_COMPONENT_RESET.String(): {
					Namespace:             "dgxc-janitor",
					Version:               "v1alpha1",
					ApiGroup:              "janitor.dgxc.nvidia.com",
					Kind:                  "RebootNode",
					CompleteConditionType: "NodeReady",
					// Missing TemplateFileName - this should cause initialization to fail
				},
			},
		}
		resultClient, err := NewRemediationClient(nil, false, testConfig)
		// Should fail with specific error about missing template file configuration
		assert.Error(t, err)
		assert.Nil(t, resultClient)
		assert.Contains(t, err.Error(), "is missing template file configuration")
		assert.Contains(t, err.Error(), protos.RecommendedAction_COMPONENT_RESET.String())
	})

	t.Run("EmptyTemplateFileName", func(t *testing.T) {
		// Create the template file for RESTART_BM so we can test COMPONENT_RESET empty template

		templateContent := `apiVersion: janitor.dgxc.nvidia.com/v1alpha1
kind: RebootNode
metadata:
  name: test-{{ .NodeName }}-{{ .HealthEventID }}
spec:
  nodeName: {{ .NodeName }}
  force: false`

		assert.NoError(t, os.WriteFile(filepath.Join(tempDir, "rebootnode-template.yaml"), []byte(templateContent), 0644))

		testConfig := config.TomlConfig{
			Template: config.Template{
				MountPath: tempDir,
			},

			RemediationActions: map[string]config.MaintenanceResource{
				protos.RecommendedAction_RESTART_BM.String(): {
					Namespace:             "dgxc-janitor",
					Version:               "v1alpha1",
					ApiGroup:              "janitor.dgxc.nvidia.com",
					Kind:                  "RebootNode",
					CompleteConditionType: "NodeReady",
					TemplateFileName:      "rebootnode-template.yaml",
				},
				protos.RecommendedAction_COMPONENT_RESET.String(): {
					Namespace:             "dgxc-janitor",
					Version:               "v1alpha1",
					ApiGroup:              "janitor.dgxc.nvidia.com",
					Kind:                  "RebootNode",
					CompleteConditionType: "NodeReady",
					TemplateFileName:      "", // Empty TemplateFileName - should cause failure
				},
			},
		}

		resultClient, err := NewRemediationClient(nil, false, testConfig)

		// Should fail with specific error about missing template file configuration
		assert.Error(t, err)
		assert.Nil(t, resultClient)
		assert.Contains(t, err.Error(), "is missing template file configuration")
		assert.Contains(t, err.Error(), protos.RecommendedAction_COMPONENT_RESET.String())
	})
}

func TestCreateRebootNodeResource(t *testing.T) {
	tests := []struct {
		name              string
		nodeName          string
		dryRun            bool
		recommendedAction protos.RecommendedAction
		expectedError     bool
		existingObjects   []client.Object
	}{
		{
			name:              "Node does not exist, returns error",
			nodeName:          "test-node-1",
			dryRun:            false,
			recommendedAction: protos.RecommendedAction_RESTART_BM,
			expectedError:     true,
		},
		{
			name:              "Successful rebootnode creation",
			nodeName:          "test-node-1",
			dryRun:            false,
			recommendedAction: protos.RecommendedAction_RESTART_BM,
			expectedError:     false,
			existingObjects: []client.Object{
				&corev1.Node{
					Name: "test-node-1",
				},
			},
		},
		{
			name:              "dry run",
			nodeName:          "test-node-1",
			dryRun:            true,
			recommendedAction: protos.RecommendedAction_RESTART_BM,
			expectedError:     false,
			existingObjects: []client.Object{
				&corev1.Node{
					Name: "test-node-1",
				},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fakeClient := fake.NewClientBuilder().
				WithObjects(tt.existingObjects...).
				Build()

			// Create Template
			tmpl := template.New("rebootnode")
			tmpl, err := tmpl.Parse(`apiVersion: {{.ApiGroup}}/{{.Version}}
kind: RebootNode
metadata:
  name: maintenance-{{.NodeName}}-{{.HealthEventID}}
spec:
  nodeName: {{.NodeName}}`)
			assert.NoError(t, err)

			remediationConfig := config.TomlConfig{
				RemediationActions: map[string]config.MaintenanceResource{
					protos.RecommendedAction_RESTART_BM.String(): {
						Version:          "v1alpha1",
						ApiGroup:         "janitor.dgxc.nvidia.com",
						Kind:             "RebootNode",
						TemplateFileName: "test.yaml",
					},
					protos.RecommendedAction_COMPONENT_RESET.String(): {
						Version:          "v1alpha1",
						ApiGroup:         "janitor.dgxc.nvidia.com",
						Kind:             "RebootNode",
						TemplateFileName: "gpu-reset.yaml",
					},
				},
			}
			// Create templates map
			templates := map[string]*template.Template{
				protos.RecommendedAction_RESTART_BM.String():      tmpl,
				protos.RecommendedAction_COMPONENT_RESET.String(): tmpl,
			}

			remediationClient := &FaultRemediationClient{
				client:            fakeClient,
				dryRunMode:        []string{},
				remediationConfig: remediationConfig,
				templates:         templates,
			}
			if tt.dryRun {
				remediationClient.dryRunMode = []string{metav1.DryRunAll}
			}

			// Create a HealthEventData object
			healthEventDoc := &events.HealthEventData{
				ID: uuid.New().String(),
				HealthEvent: &protos.HealthEvent{
					NodeName:          tt.nodeName,
					RecommendedAction: tt.recommendedAction,
				},
			}
			groupConfig, err := common.GetGroupConfigForEvent(remediationConfig.RemediationActions,
				healthEventDoc.HealthEvent)
			assert.NoError(t, err)

			// Test CreateMaintenanceResource
			crName, err := remediationClient.CreateMaintenanceResource(context.Background(), healthEventDoc, groupConfig)
			if tt.expectedError {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}

			if !tt.expectedError && !tt.dryRun {
				assert.NotEmpty(t, crName, "CR name should be returned on success")

				// validate object was created
				gvk := schema.GroupVersionKind{
					Group:   "janitor.dgxc.nvidia.com",
					Version: "v1alpha1",
					Kind:    "RebootNode",
				}

				createdObject := &unstructured.Unstructured{}
				createdObject.SetGroupVersionKind(gvk)
				err = fakeClient.Get(context.Background(), types.NamespacedName{
					Name: crName,
				}, createdObject)

				assert.NoError(t, err)
			}
			if tt.dryRun {
				// validate object was created
				gvk := schema.GroupVersionKind{
					Group:   "janitor.dgxc.nvidia.com",
					Version: "v1alpha1",
					Kind:    "RebootNode",
				}

				createdObject := &unstructured.Unstructured{}
				createdObject.SetGroupVersionKind(gvk)
				err = fakeClient.Get(context.Background(), types.NamespacedName{
					Name: crName,
				}, createdObject)
				assert.Error(t, err)
				assert.True(t, apierrors.IsNotFound(err))
			}
		})
	}
}

func TestRunLogCollectorJob(t *testing.T) {
	eventId := "12345"
	jobNamespace := "test"
	nodeName := "test-node-1"
	labels := map[string]string{
		logCollectorNodeLabel:  nodeName,
		logCollectorEventLabel: eventId,
	}

	tests := []struct {
		name             string
		templateDir      string
		dryRun           bool
		expectedError    bool
		expectedJobCount int
		requeueTime      time.Duration
		existingObjects  []client.Object
	}{
		{
			name:          "No template file, returns error",
			dryRun:        false,
			expectedError: true,
		},
		{
			name:             "Successful job creation",
			dryRun:           false,
			expectedError:    false,
			expectedJobCount: 1,
			templateDir:      "templates",
			requeueTime:      10 * time.Second,
		},
		{
			name:          "Skip creation with dry run",
			dryRun:        true,
			expectedError: false,
		},
		{
			name:             "error state if multiple jobs exist for same event and node",
			dryRun:           false,
			templateDir:      "templates",
			expectedJobCount: 2,
			expectedError:    true,
			existingObjects: []client.Object{
				&batchv1.Job{
					Name:      "test1",
					Namespace: jobNamespace,
					Labels:    labels,
				},
				&batchv1.Job{
					Name:      "test2",
					Namespace: jobNamespace,
					Labels:    labels,
				},
			},
		},
		{
			name:             "job already exists, not completed",
			dryRun:           false,
			templateDir:      "templates",
			expectedJobCount: 1,
			expectedError:    false,
			existingObjects: []client.Object{
				&batchv1.Job{
					Name:              "test1",
					Namespace:         jobNamespace,
					Labels:            labels,
					CreationTimestamp: metav1.Now(),
				},
			},
			requeueTime: 10 * time.Second,
		},
		{
			name:             "job already exists and succeeded",
			dryRun:           false,
			templateDir:      "templates",
			expectedJobCount: 1,
			expectedError:    false,
			existingObjects: []client.Object{
				&batchv1.Job{
					Name:              "test1",
					Namespace:         jobNamespace,
					Labels:            labels,
					CreationTimestamp: metav1.Now(),
					Status: batchv1.JobStatus{
						Conditions: []batchv1.JobCondition{
							{
								Type:   batchv1.JobComplete,
								Status: corev1.ConditionTrue,
							},
						},
						CompletionTime: new(metav1.Now()),
						StartTime:      new(metav1.Now()),
					},
				},
			},
		},
		{
			name:             "job already exists and failed",
			dryRun:           false,
			templateDir:      "templates",
			expectedJobCount: 1,
			expectedError:    false,
			existingObjects: []client.Object{
				&batchv1.Job{
					Name:              "test1",
					Namespace:         jobNamespace,
					Labels:            labels,
					CreationTimestamp: metav1.Now(),
					Status: batchv1.JobStatus{
						Conditions: []batchv1.JobCondition{
							{
								Type:   batchv1.JobFailed,
								Status: corev1.ConditionTrue,
							},
						},
						CompletionTime: new(metav1.Now()),
						StartTime:      new(metav1.Now()),
					},
				},
			},
		},
		{
			name:             "job timed out",
			dryRun:           false,
			templateDir:      "templates",
			expectedJobCount: 1,
			expectedError:    false,
			existingObjects: []client.Object{
				&batchv1.Job{
					Name:      "test1",
					Namespace: jobNamespace,
					Labels:    labels,
					CreationTimestamp: metav1.Time{
						Time: metav1.Now().Add(-15 * time.Minute),
					},
					Status: batchv1.JobStatus{
						CompletionTime: new(metav1.Now()),
						StartTime:      new(metav1.Now()),
					},
				},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fakeClient := fake.NewClientBuilder().
				WithObjects(tt.existingObjects...).
				WithStatusSubresource(tt.existingObjects...).
				Build()

			remediationClient := &FaultRemediationClient{
				client:            fakeClient,
				dryRunMode:        []string{},
				templateMountPath: tt.templateDir,
			}
			if tt.dryRun {
				remediationClient.dryRunMode = []string{metav1.DryRunAll}
			}

			// Test Run Log Collector
			result, err := remediationClient.RunLogCollectorJob(context.Background(), nodeName, eventId)
			if tt.expectedError {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}
			assert.Equal(t, result.RequeueAfter, tt.requeueTime)

			existingJobs := &batchv1.JobList{}
			err = fakeClient.List(
				context.TODO(),
				existingJobs,
				client.MatchingLabels(labels),
				client.InNamespace(jobNamespace),
			)
			assert.NoError(t, err)

			assert.Len(t, existingJobs.Items, tt.expectedJobCount)

		})
	}
}

func TestLogCollectorNodeLabelValue(t *testing.T) {
	short := "test-node-1"
	assert.Equal(t, short, logCollectorNodeLabelValue(short))

	exact := strings.Repeat("a", 63)
	assert.Equal(t, exact, logCollectorNodeLabelValue(exact))

	// Same first 63 characters, and a '.' where truncation would otherwise end the value.
	base := "gpu-node-" + strings.Repeat("a", 44) + ".rack.example.com"
	long1 := base + ".dc1"
	long2 := base + ".dc2"

	for _, name := range []string{long1, long2} {
		value := logCollectorNodeLabelValue(name)
		assert.Empty(t, validation.IsValidLabelValue(value), "invalid label value %q", value)
		assert.Equal(t, value, logCollectorNodeLabelValue(name), "label value must be deterministic")
	}

	assert.NotEqual(t, logCollectorNodeLabelValue(long1), logCollectorNodeLabelValue(long2))
}

func TestRunLogCollectorJob_LongNodeName(t *testing.T) {
	nodeName := "gpu-node-" + strings.Repeat("a", 44) + ".rack.example.com.dc1"
	fakeClient := fake.NewClientBuilder().Build()
	remediationClient := &FaultRemediationClient{
		client:            fakeClient,
		dryRunMode:        []string{},
		templateMountPath: "templates",
	}

	_, err := remediationClient.RunLogCollectorJob(context.Background(), nodeName, "12345")
	require.NoError(t, err)

	jobs := &batchv1.JobList{}
	require.NoError(t, fakeClient.List(context.Background(), jobs))
	require.Len(t, jobs.Items, 1)

	job := jobs.Items[0]
	assert.Empty(t, validation.IsValidLabelValue(job.Labels[logCollectorNodeLabel]),
		"invalid label value %q", job.Labels[logCollectorNodeLabel])
	assert.Equal(t, nodeName, job.Spec.Template.Spec.NodeName)
}

func TestRemediationClientGetters(t *testing.T) {
	fakeClient := fake.NewClientBuilder().Build()
	cfg := config.TomlConfig{
		Template: config.Template{MountPath: "templates"},
		RemediationActions: map[string]config.MaintenanceResource{
			protos.RecommendedAction_RESTART_BM.String(): {
				Version: "v1alpha1", ApiGroup: "janitor.dgxc.nvidia.com", Kind: "RebootNode",
				TemplateFileName: "rebootnode-template.yaml",
			},
		},
	}
	c, err := NewRemediationClient(fakeClient, false, cfg)
	require.NoError(t, err)
	assert.NotNil(t, c.GetAnnotationManager())
	assert.NotNil(t, c.GetStatusChecker())
	assert.Equal(t, "templates", c.GetConfig().Template.MountPath)
}

const (
	collisionNode    = "node-a"
	collisionEventID = "event-1"
	collisionGPUA    = "GPU-aaaa"
	collisionGPUB    = "GPU-bbbb"
	collisionCRName  = "maintenance-" + collisionNode + "-" + collisionEventID
	collisionGroupA  = "reset-" + collisionGPUA
)

var gpuResetGVK = schema.GroupVersionKind{Group: "janitor.dgxc.nvidia.com", Version: "v1alpha1", Kind: "GPUReset"}

func gpuResetCR(spec map[string]any, annotations map[string]string) *unstructured.Unstructured {
	cr := &unstructured.Unstructured{}
	cr.SetGroupVersionKind(gpuResetGVK)
	cr.SetName(collisionCRName)
	cr.SetAnnotations(annotations)
	cr.Object["spec"] = spec

	return cr
}

func gpuResetSpec(node string, uuids ...any) map[string]any {
	return map[string]any{"nodeName": node, "selector": map[string]any{"uuids": uuids}}
}

// newCollisionTest returns a client that renders the shipped GPUReset spec, and an event that lists GPU A
// before GPU B, so the selector picks A.
func newCollisionTest(t *testing.T, k8sClient client.Client) (*FaultRemediationClient, *events.HealthEventData,
	*common.EquivalenceGroupConfig) {
	t.Helper()

	tmpl, err := template.New("gpureset").Parse(`apiVersion: {{.ApiGroup}}/{{.Version}}
kind: GPUReset
metadata:
  name: maintenance-{{.NodeName}}-{{.HealthEventID}}
spec:
  nodeName: {{.NodeName}}
  selector:
    uuids:
      - {{.ImpactedEntityScopeValue}}`)
	require.NoError(t, err)

	actions := map[string]config.MaintenanceResource{
		protos.RecommendedAction_COMPONENT_RESET.String(): {
			Version: "v1alpha1", ApiGroup: "janitor.dgxc.nvidia.com", Kind: "GPUReset",
			TemplateFileName: "gpu-reset.yaml", EquivalenceGroup: "reset", ImpactedEntityScope: "GPU_UUID",
		},
	}
	remediationClient := &FaultRemediationClient{
		client:            k8sClient,
		remediationConfig: config.TomlConfig{RemediationActions: actions},
		templates:         map[string]*template.Template{protos.RecommendedAction_COMPONENT_RESET.String(): tmpl},
	}

	eventData := &events.HealthEventData{
		ID: collisionEventID,
		HealthEvent: &protos.HealthEvent{
			NodeName: collisionNode, RecommendedAction: protos.RecommendedAction_COMPONENT_RESET,
			EntitiesImpacted: []*protos.Entity{
				{EntityType: "GPU_UUID", EntityValue: collisionGPUA},
				{EntityType: "GPU_UUID", EntityValue: collisionGPUB},
			},
		},
	}
	groupConfig, err := common.GetGroupConfigForEvent(actions, eventData.HealthEvent)
	require.NoError(t, err)
	require.Equal(t, collisionGroupA, groupConfig.EffectiveEquivalenceGroup)

	return remediationClient, eventData, groupConfig
}

// TestCreateMaintenanceResource_ExistingCRs: the name of a CR identifies its request. A CR that already has the name
// of the request is the CR of that request, and fault-remediation takes it without reading it. A CR for another GPU
// of the event has another name, so the request gets a CR of its own. A CR that an earlier version created under the
// name that the template renders, with no hash, is taken as the CR of the request, so a retry after an upgrade creates
// no second CR. If that CR cannot be read, nothing is created and the event is retried.
func TestCreateMaintenanceResource_ExistingCRs(t *testing.T) {
	requestA := RequestCRName(collisionCRName, collisionGPUA)
	requestB := RequestCRName(collisionCRName, collisionGPUB)

	named := func(name string, spec map[string]any) *unstructured.Unstructured {
		cr := gpuResetCR(spec, nil)
		cr.SetName(name)

		return cr
	}

	tests := []struct {
		name           string
		existing       []*unstructured.Unstructured
		legacyReadFail bool
		want           string // the name that CreateMaintenanceResource returns, empty for an error
		wantCRs        []string
		wantRead       bool // whether the CR with the request name is read
	}{
		{name: "no CR", want: requestA, wantCRs: []string{requestA}},
		{
			name: "CR with the request name, with another spec",
			existing: []*unstructured.Unstructured{
				named(requestA, map[string]any{"nodeName": collisionNode, "force": true}),
			},
			want:    requestA,
			wantCRs: []string{requestA},
		},
		{
			name:     "CR for another GPU of the event",
			existing: []*unstructured.Unstructured{named(requestB, gpuResetSpec(collisionNode, collisionGPUB))},
			want:     requestA,
			wantCRs:  []string{requestA, requestB},
		},
		{
			name:     "CR of an earlier version",
			existing: []*unstructured.Unstructured{named(collisionCRName, gpuResetSpec(collisionNode, collisionGPUA))},
			want:     collisionCRName,
			wantCRs:  []string{collisionCRName},
		},
		{name: "CR of an earlier version cannot be read", legacyReadFail: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			objects := []client.Object{&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: collisionNode}}}
			for _, cr := range tt.existing {
				objects = append(objects, cr.DeepCopy())
			}

			requestReads := 0
			fakeClient := fake.NewClientBuilder().
				WithObjects(objects...).
				WithInterceptorFuncs(interceptor.Funcs{
					Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object,
						opts ...client.GetOption) error {
						switch {
						case key.Name == requestA:
							requestReads++
						case key.Name == collisionCRName && tt.legacyReadFail:
							return errors.New("connection refused")
						}

						return c.Get(ctx, key, obj, opts...)
					},
				}).
				Build()
			remediationClient, eventData, groupConfig := newCollisionTest(t, fakeClient)

			crName, err := remediationClient.CreateMaintenanceResource(context.Background(), eventData, groupConfig)
			if tt.want == "" {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}

			assert.Equal(t, tt.want, crName)
			assert.Equal(t, tt.wantRead, requestReads > 0, "reads of the CR with the request name")

			resets := &unstructured.UnstructuredList{}
			resets.SetGroupVersionKind(gpuResetGVK.GroupVersion().WithKind("GPUResetList"))
			require.NoError(t, fakeClient.List(context.Background(), resets))

			got := map[string]*unstructured.Unstructured{}
			names := []string{}

			for i := range resets.Items {
				got[resets.Items[i].GetName()] = &resets.Items[i]
				names = append(names, resets.Items[i].GetName())
			}

			assert.ElementsMatch(t, tt.wantCRs, names, "the CRs after the create")

			for _, cr := range tt.existing {
				require.Contains(t, got, cr.GetName())
				assert.Equal(t, cr.Object["spec"], got[cr.GetName()].Object["spec"], "an existing CR stays intact")
			}

			if created, ok := got[requestA]; ok && tt.want == requestA && len(tt.existing) < len(tt.wantCRs) {
				uuids, _, err := unstructured.NestedStringSlice(created.Object, "spec", "selector", "uuids")
				require.NoError(t, err)
				assert.Equal(t, []string{collisionGPUA}, uuids, "the new CR targets the selected GPU")
				assert.Empty(t, created.GetAnnotations()["nvsentinel.nvidia.com/equivalence-group"],
					"fault-remediation writes no equivalence group marker")
			}
		})
	}
}

func TestRequestCRName(t *testing.T) {
	base := "maintenance-node-a-event-1"

	name := RequestCRName(base, "GPU-aaaa")
	assert.True(t, strings.HasPrefix(name, base+"-"), "the name keeps the rendered name")
	assert.Len(t, name, len(base)+1+requestSuffixLength)
	assert.Equal(t, name, RequestCRName(base, "GPU-aaaa"), "each try of a request gets the same name")
	assert.NotEqual(t, name, RequestCRName(base, "GPU-bbbb"), "each target gets its own name")
	assert.NotEqual(t, name, RequestCRName(base, ""), "a device target differs from no target")
	assert.Empty(t, validation.IsDNS1123Subdomain(name))

	long := strings.Repeat("a", validation.DNS1123SubdomainMaxLength)
	bounded := RequestCRName(long, "GPU-aaaa")
	assert.Len(t, bounded, validation.DNS1123SubdomainMaxLength)
	assert.Empty(t, validation.IsDNS1123Subdomain(bounded))
	assert.Equal(t, bounded, RequestCRName(long, "GPU-aaaa"), "a long name is stable")

	// A rendered name that equals the shortened form of another long name still gets a CR name of its own.
	shortened := boundName(long, validation.DNS1123SubdomainMaxLength-requestSuffixLength-1)
	assert.NotEqual(t, bounded, RequestCRName(shortened, "GPU-aaaa"))
}

// RequestName returns the metadata.name of the rendered template, because Kubernetes mode finds each maintenance CR
// by its name after a restart (ADR-067). A template that renders no name, for example one with only generateName, is
// an error.
// TestRequestName_LongNodeName_BoundsTheName proves that a request name fits the 253 characters of an object name. A
// valid Node name of 210 characters and the event ID of Kubernetes mode give a rendered name of 261 characters.
func TestRequestName_LongNodeName_BoundsTheName(t *testing.T) {
	tmpl, err := template.New("rebootnode").Parse("apiVersion: {{.ApiGroup}}/{{.Version}}\nkind: RebootNode\n" +
		"metadata:\n  name: maintenance-{{.NodeName}}-{{.HealthEventID}}\nspec:\n  nodeName: {{.NodeName}}\n")
	require.NoError(t, err)

	action := protos.RecommendedAction_RESTART_BM.String()
	c := &FaultRemediationClient{
		remediationConfig: config.TomlConfig{RemediationActions: map[string]config.MaintenanceResource{
			action: {Version: "v1alpha1", ApiGroup: "janitor.dgxc.nvidia.com", Kind: "RebootNode"},
		}},
		templates: map[string]*template.Template{action: tmpl},
	}

	node := strings.Repeat("a", 62) + "." + strings.Repeat("b", 62) + "." + strings.Repeat("c", 62) + "." +
		strings.Repeat("d", 21)
	require.Len(t, node, 210)
	require.Empty(t, validation.IsDNS1123Subdomain(node), "the Node name must be valid")

	event := &protos.HealthEvent{NodeName: node, RecommendedAction: protos.RecommendedAction_RESTART_BM}
	name := func(eventID string) string {
		got, err := c.RequestName(t.Context(), "RESTART_BM", event, eventID, &common.EquivalenceGroupConfig{})
		require.NoError(t, err)

		return got
	}

	first := name("77848b27-c0ee-47f5-a8af-dd361835f920-1")
	assert.LessOrEqual(t, len(first), validation.DNS1123SubdomainMaxLength)
	assert.Empty(t, validation.IsDNS1123Subdomain(first), "the name must be a valid object name")
	assert.True(t, strings.HasPrefix(first, "maintenance-"+node[:150]), "the name keeps its start")
	assert.Equal(t, first, name("77848b27-c0ee-47f5-a8af-dd361835f920-1"), "each try gets the same name")
	assert.NotEqual(t, first, name("77848b27-c0ee-47f5-a8af-dd361835f920-2"), "each fault gets its own name")
}

func TestRequestName_Templates_NeedAMetadataName(t *testing.T) {
	tests := []struct {
		name     string
		metadata string // the metadata line of the template
		want     string
		wantErr  bool
	}{
		{name: "template with a name", metadata: "name: maintenance-{{.NodeName}}-{{.HealthEventID}}",
			want: "maintenance-node-1-event-1"},
		{name: "template with only generateName", metadata: "generateName: maintenance-{{.NodeName}}-", wantErr: true},
		{name: "name from the span ID", metadata: "name: maintenance-{{.NodeName}}-{{.SpanID}}", wantErr: true},
		{name: "name from the trace ID", metadata: "name: maintenance-{{.TraceID}}-{{.NodeName}}", wantErr: true},
		{name: "name that is not a valid object name", metadata: "name: maintenance/{{.NodeName}}", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tmpl, err := template.New("rebootnode").Parse("apiVersion: {{.ApiGroup}}/{{.Version}}\nkind: RebootNode\n" +
				"metadata:\n  " + tt.metadata + "\nspec:\n  nodeName: {{.NodeName}}\n")
			require.NoError(t, err)

			action := protos.RecommendedAction_RESTART_BM.String()
			c := &FaultRemediationClient{
				remediationConfig: config.TomlConfig{RemediationActions: map[string]config.MaintenanceResource{
					action: {Version: "v1alpha1", ApiGroup: "janitor.dgxc.nvidia.com", Kind: "RebootNode"},
				}},
				templates: map[string]*template.Template{action: tmpl},
			}

			event := &protos.HealthEvent{NodeName: "node-1", RecommendedAction: protos.RecommendedAction_RESTART_BM}

			got, err := c.RequestName(t.Context(), action, event, "event-1", &common.EquivalenceGroupConfig{})
			if tt.wantErr {
				require.Error(t, err)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, RequestCRName(tt.want, ""), got)
		})
	}
}

// TestTemplateDataFromEvent_ActionCodeOfTheSelectedAction checks that .RecommendedAction is the code of the selected
// action, not of the event, so a template that branches on the code renders the operation of the selected entry.
func TestTemplateDataFromEvent_ActionCodeOfTheSelectedAction(t *testing.T) {
	tests := []struct {
		name     string
		selected string
		want     protos.RecommendedAction
	}{
		{name: "the action of the event", selected: "COMPONENT_RESET", want: protos.RecommendedAction_COMPONENT_RESET},
		{name: "a built-in action selected in place of the event's", selected: "REPLACE_VM",
			want: protos.RecommendedAction_REPLACE_VM},
		{name: "a custom action", selected: "EXTERNAL_REPAIR", want: protos.RecommendedAction_CUSTOM},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			he := &protos.HealthEvent{NodeName: "node-a", RecommendedAction: protos.RecommendedAction_COMPONENT_RESET}

			data := templateDataFromEvent(he, "event-a", "", "", tt.selected, "", config.MaintenanceResource{})
			assert.Equal(t, tt.want, data.RecommendedAction)
			assert.Equal(t, tt.selected, data.RecommendedActionName)
			assert.Equal(t, protos.RecommendedAction_COMPONENT_RESET, data.HealthEvent.GetRecommendedAction(),
				"the event itself is unchanged")
		})
	}
}
