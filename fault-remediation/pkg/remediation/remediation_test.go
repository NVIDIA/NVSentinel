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
	"github.com/google/uuid"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/common"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/config"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/crstatus"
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

func getCollisionCR(t *testing.T, k8sClient client.Client) *unstructured.Unstructured {
	t.Helper()

	cr := &unstructured.Unstructured{}
	cr.SetGroupVersionKind(gpuResetGVK)
	require.NoError(t, k8sClient.Get(context.Background(), types.NamespacedName{Name: collisionCRName}, cr))

	return cr
}

// A create that hits AlreadyExists reuses the existing CR only for the same target and group, and leaves any other
// CR intact. TestGPUResetTargetMatches covers the other target shapes.
func TestCreateMaintenanceResource_ExistingCRWithSameName_ReusedOnlyForSameTarget(t *testing.T) {
	tests := []struct {
		name         string
		existing     *unstructured.Unstructured
		wantMismatch bool
	}{
		{name: "exact match", existing: gpuResetCR(gpuResetSpec(collisionNode, collisionGPUA), nil)},
		{
			name:     "marker for the same group",
			existing: gpuResetCR(gpuResetSpec(collisionNode, collisionGPUA), map[string]string{"nvsentinel.nvidia.com/equivalence-group": collisionGroupA}),
		},
		{
			name: "selected UUID only in an unrelated field",
			existing: gpuResetCR(map[string]any{
				"nodeName": collisionNode,
				"selector": map[string]any{"uuids": []any{collisionGPUB}},
				"diagnostics": map[string]any{
					"impactedEntities": []any{collisionGPUA, collisionGPUB},
					"selector":         map[string]any{"uuids": []any{collisionGPUA}},
				},
			}, nil),
			wantMismatch: true,
		},
		{
			name: "extra PCI bus ID",
			existing: gpuResetCR(map[string]any{
				"nodeName": collisionNode,
				"selector": map[string]any{"uuids": []any{collisionGPUA}, "pciBusIDs": []any{"0000:02:00.0"}},
			}, nil),
			wantMismatch: true,
		},
		{
			name:         "marker for another group",
			existing:     gpuResetCR(gpuResetSpec(collisionNode, collisionGPUA), map[string]string{"nvsentinel.nvidia.com/equivalence-group": "reset"}),
			wantMismatch: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fakeClient := fake.NewClientBuilder().
				WithObjects(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: collisionNode}}, tt.existing.DeepCopy()).
				Build()
			remediationClient, eventData, groupConfig := newCollisionTest(t, fakeClient)

			crName, err := remediationClient.CreateMaintenanceResource(context.Background(), eventData, groupConfig)

			kept := getCollisionCR(t, fakeClient)
			assert.Equal(t, tt.existing.Object["spec"], kept.Object["spec"], "the existing CR must stay intact")
			assert.Equal(t, tt.existing.GetAnnotations(), kept.GetAnnotations(), "the existing CR must stay intact")

			if !tt.wantMismatch {
				require.NoError(t, err)
				require.Equal(t, collisionCRName, crName)

				return
			}

			require.ErrorIs(t, err, ErrMaintenanceCRTargetMismatch)
			require.True(t, IsMaintenanceCRCollision(err))
			require.Empty(t, crName)
		})
	}
}

// A CR that fault-remediation creates names its equivalence group, so a later CR that takes the name of a deleted
// CR cannot serve the deleted CR's group.
func TestCreateMaintenanceResource_NewCRCarriesEquivalenceGroupMarker(t *testing.T) {
	fakeClient := fake.NewClientBuilder().
		WithObjects(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: collisionNode}}).
		Build()
	remediationClient, eventData, groupConfig := newCollisionTest(t, fakeClient)

	crName, err := remediationClient.CreateMaintenanceResource(context.Background(), eventData, groupConfig)
	require.NoError(t, err)
	require.Equal(t, collisionCRName, crName)

	created := getCollisionCR(t, fakeClient)
	assert.Equal(t, collisionGroupA, created.GetAnnotations()["nvsentinel.nvidia.com/equivalence-group"])
	assert.Equal(t, gpuResetSpec(collisionNode, collisionGPUA), created.Object["spec"])
}

// The CR that holds the name can vanish between the create that reports AlreadyExists and the read that checks
// it, or the read can fail. The create runs once more after a NotFound read. A CR that still cannot be read is
// reported as ErrMaintenanceCRUnverified, which callers retry, never as a remediation failure.
func TestCreateMaintenanceResource_UnverifiedCollision(t *testing.T) {
	alreadyExists := apierrors.NewAlreadyExists(schema.GroupResource{Group: gpuResetGVK.Group, Resource: "gpuresets"},
		collisionCRName)
	notFound := apierrors.NewNotFound(schema.GroupResource{Group: gpuResetGVK.Group, Resource: "gpuresets"},
		collisionCRName)

	tests := []struct {
		name            string
		alreadyExistsN  int
		getErr          error
		wantErr         error
		wantCreateCalls int
		wantCreated     bool
	}{
		{
			name: "deleted between create and read, created on retry", alreadyExistsN: 1, getErr: notFound,
			wantCreateCalls: 2, wantCreated: true,
		},
		{
			name: "deleted again before the second read", alreadyExistsN: 2, getErr: notFound,
			wantErr: ErrMaintenanceCRUnverified, wantCreateCalls: 2,
		},
		{
			name: "read fails", alreadyExistsN: 1, getErr: apierrors.NewServiceUnavailable("etcd timeout"),
			wantErr: ErrMaintenanceCRUnverified, wantCreateCalls: 1,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			createCalls := 0
			fakeClient := fake.NewClientBuilder().
				WithObjects(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: collisionNode}}).
				WithInterceptorFuncs(interceptor.Funcs{
					Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
						createCalls++
						if createCalls <= tt.alreadyExistsN {
							return alreadyExists
						}

						return c.Create(ctx, obj, opts...)
					},
					Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object,
						opts ...client.GetOption) error {
						if key.Name == collisionCRName {
							return tt.getErr
						}

						return c.Get(ctx, key, obj, opts...)
					},
				}).
				Build()
			remediationClient, eventData, groupConfig := newCollisionTest(t, fakeClient)

			crName, err := remediationClient.CreateMaintenanceResource(context.Background(), eventData, groupConfig)
			assert.Equal(t, tt.wantCreateCalls, createCalls)

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				require.True(t, IsMaintenanceCRCollision(err), "callers must retry the event")
				require.NotErrorIs(t, err, ErrMaintenanceCRTargetMismatch)
				require.Empty(t, crName)

				return
			}

			require.NoError(t, err)
			require.Equal(t, collisionCRName, crName)
		})
	}
}

// A GPUReset targets its node and its complete selector. Janitor resets every UUID and PCI bus ID in the selector,
// and an omitted or empty selector resets all GPUs.
func TestGPUResetTargetMatches(t *testing.T) {
	scoped := func(fields map[string]any) map[string]any {
		return map[string]any{"nodeName": "node-a", "selector": fields}
	}

	tests := []struct {
		name     string
		desired  any
		existing any
		want     bool
	}{
		{
			name:    "exact match",
			desired: scoped(map[string]any{"uuids": []any{"GPU-a"}}), existing: scoped(map[string]any{"uuids": []any{"GPU-a"}}),
			want: true,
		},
		{
			name:    "same sets in another order, with defaulted fields",
			desired: scoped(map[string]any{"uuids": []any{"GPU-a", "GPU-b"}}),
			existing: map[string]any{
				"nodeName":       "node-a",
				"selector":       map[string]any{"uuids": []any{"GPU-b", "GPU-a", "GPU-b"}, "pciBusIDs": []any{}},
				"timeoutSeconds": int64(600),
			},
			want: true,
		},
		{
			name:     "another GPU",
			desired:  scoped(map[string]any{"uuids": []any{"GPU-a"}}),
			existing: scoped(map[string]any{"uuids": []any{"GPU-b"}}),
		},
		{
			name:     "broader selector",
			desired:  scoped(map[string]any{"uuids": []any{"GPU-a"}}),
			existing: scoped(map[string]any{"uuids": []any{"GPU-a", "GPU-b"}}),
		},
		{
			name:     "extra PCI bus ID",
			desired:  scoped(map[string]any{"uuids": []any{"GPU-a"}}),
			existing: scoped(map[string]any{"uuids": []any{"GPU-a"}, "pciBusIDs": []any{"0000:02:00.0"}}),
		},
		{
			name:     "omitted selector against a scoped one",
			desired:  map[string]any{"nodeName": "node-a"},
			existing: scoped(map[string]any{"uuids": []any{"GPU-a"}}),
		},
		{
			name:     "scoped selector against an omitted one",
			desired:  scoped(map[string]any{"uuids": []any{"GPU-a"}}),
			existing: map[string]any{"nodeName": "node-a"},
		},
		{
			name:    "omitted selector equals an empty selector",
			desired: map[string]any{"nodeName": "node-a"}, existing: scoped(map[string]any{}),
			want: true,
		},
		{
			name:    "empty lists equal an empty selector",
			desired: scoped(map[string]any{"uuids": []any{}}), existing: scoped(map[string]any{}),
			want: true,
		},
		{
			name:     "wrong node",
			desired:  scoped(map[string]any{"uuids": []any{"GPU-a"}}),
			existing: map[string]any{"nodeName": "node-b", "selector": map[string]any{"uuids": []any{"GPU-a"}}},
		},
		{
			name:     "unknown selector field",
			desired:  scoped(map[string]any{"uuids": []any{"GPU-a"}}),
			existing: scoped(map[string]any{"uuids": []any{"GPU-a"}, "indexes": []any{"0"}}),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, gpuResetTargetMatches(tt.desired, tt.existing))
		})
	}
}

// Only the Janitor GPUReset is checked before reuse. For any other kind, an existing CR with the generated name is
// reused as success without reading it, even if its spec differs, so a template change cannot hold the event.
func TestCreateMaintenanceResource_ExistingCROfOtherKind_ReusedWithoutCheck(t *testing.T) {
	tests := []struct {
		name string
		gvk  schema.GroupVersionKind
	}{
		{name: "RebootNode", gvk: schema.GroupVersionKind{Group: "janitor.dgxc.nvidia.com", Version: "v1alpha1", Kind: "RebootNode"}},
		{name: "GPUReset of another API group", gvk: schema.GroupVersionKind{Group: "example.com", Version: "v1", Kind: "GPUReset"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			existing := &unstructured.Unstructured{}
			existing.SetGroupVersionKind(tt.gvk)
			existing.SetName(collisionCRName)
			existing.Object["spec"] = map[string]any{"nodeName": collisionNode, "force": true}

			crGets := 0
			fakeClient := fake.NewClientBuilder().
				WithObjects(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: collisionNode}}, existing.DeepCopy()).
				WithInterceptorFuncs(interceptor.Funcs{
					Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object,
						opts ...client.GetOption) error {
						if key.Name == collisionCRName {
							crGets++
						}

						return c.Get(ctx, key, obj, opts...)
					},
				}).
				Build()

			tmpl, err := template.New("cr").Parse(`apiVersion: {{.ApiGroup}}/{{.Version}}
kind: ` + tt.gvk.Kind + `
metadata:
  name: maintenance-{{.NodeName}}-{{.HealthEventID}}
spec:
  nodeName: {{.NodeName}}
  force: false`)
			require.NoError(t, err)

			actions := map[string]config.MaintenanceResource{
				protos.RecommendedAction_RESTART_BM.String(): {
					Version: tt.gvk.Version, ApiGroup: tt.gvk.Group, Kind: tt.gvk.Kind, TemplateFileName: "cr.yaml",
				},
			}
			remediationClient := &FaultRemediationClient{
				client:            fakeClient,
				remediationConfig: config.TomlConfig{RemediationActions: actions},
				templates:         map[string]*template.Template{protos.RecommendedAction_RESTART_BM.String(): tmpl},
			}
			eventData := &events.HealthEventData{
				ID:          collisionEventID,
				HealthEvent: &protos.HealthEvent{NodeName: collisionNode, RecommendedAction: protos.RecommendedAction_RESTART_BM},
			}
			groupConfig, err := common.GetGroupConfigForEvent(actions, eventData.HealthEvent)
			require.NoError(t, err)

			crName, err := remediationClient.CreateMaintenanceResource(context.Background(), eventData, groupConfig)
			require.NoError(t, err)
			assert.Equal(t, collisionCRName, crName)
			assert.Zero(t, crGets, "the existing CR must not be read")

			kept := &unstructured.Unstructured{}
			kept.SetGroupVersionKind(tt.gvk)
			require.NoError(t, fakeClient.Get(context.Background(), types.NamespacedName{Name: collisionCRName}, kept))
			assert.Equal(t, existing.Object["spec"], kept.Object["spec"], "the existing CR must stay intact")
		})
	}
}

// A RebootNode gets no equivalence group marker. If its group changes while its CR exists, the reused CR still counts
// for the event's new group, so the event does not create and reuse the CR forever.
func TestCreateMaintenanceResource_RebootNodeReusedForAnotherGroup_CountsForEventGroup(t *testing.T) {
	gvk := schema.GroupVersionKind{Group: "janitor.dgxc.nvidia.com", Version: "v1alpha1", Kind: "RebootNode"}
	action := protos.RecommendedAction_RESTART_BM.String()
	fakeClient := fake.NewClientBuilder().
		WithObjects(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: collisionNode}}).
		Build()

	tmpl, err := template.New("rebootnode").Parse(`apiVersion: {{.ApiGroup}}/{{.Version}}
kind: RebootNode
metadata:
  name: maintenance-{{.NodeName}}-{{.HealthEventID}}
spec:
  nodeName: {{.NodeName}}`)
	require.NoError(t, err)

	eventData := &events.HealthEventData{
		ID:          collisionEventID,
		HealthEvent: &protos.HealthEvent{NodeName: collisionNode, RecommendedAction: protos.RecommendedAction_RESTART_BM},
	}

	var actions map[string]config.MaintenanceResource

	for _, group := range []string{"restart", "reboot"} {
		actions = map[string]config.MaintenanceResource{
			action: {
				Version: gvk.Version, ApiGroup: gvk.Group, Kind: gvk.Kind, TemplateFileName: "rebootnode.yaml",
				EquivalenceGroup: group,
			},
		}
		remediationClient := &FaultRemediationClient{
			client:            fakeClient,
			remediationConfig: config.TomlConfig{RemediationActions: actions},
			templates:         map[string]*template.Template{action: tmpl},
		}
		groupConfig, err := common.GetGroupConfigForEvent(actions, eventData.HealthEvent)
		require.NoError(t, err)
		require.Equal(t, group, groupConfig.EffectiveEquivalenceGroup)

		crName, err := remediationClient.CreateMaintenanceResource(context.Background(), eventData, groupConfig)
		require.NoError(t, err)
		require.Equal(t, collisionCRName, crName)
	}

	cr := &unstructured.Unstructured{}
	cr.SetGroupVersionKind(gvk)
	require.NoError(t, fakeClient.Get(context.Background(), types.NamespacedName{Name: collisionCRName}, cr))
	assert.NotContains(t, cr.GetAnnotations(), crstatus.EquivalenceGroupAnnotationKey)

	state, err := crstatus.NewCRStatusChecker(fakeClient, actions, false).
		GetCRState(context.Background(), action, collisionCRName, "reboot")
	require.NoError(t, err)
	assert.Equal(t, crstatus.CRStateInProgress, state, "the reused CR must count for the event's group")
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
			assert.Equal(t, tt.want, got)
		})
	}
}
