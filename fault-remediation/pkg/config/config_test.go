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

package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/BurntSushi/toml"

	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/data-models/pkg/model/modeltest"
)

func TestTomlConfig_Validate(t *testing.T) {
	// Create temp directory for template files
	tempDir, err := os.MkdirTemp("", "config-test-*")
	if err != nil {
		t.Fatalf("Failed to create temp dir: %v", err)
	}

	defer os.RemoveAll(tempDir)

	// Create template files for valid test cases
	templateFiles := []string{"template-a.yaml", "template-b.yaml", "template.yaml"}
	for _, f := range templateFiles {
		if err := os.WriteFile(filepath.Join(tempDir, f), []byte("apiVersion: v1"), 0644); err != nil {
			t.Fatalf("Failed to create template file %s: %v", f, err)
		}
	}

	accelEntityTypes := modeltest.GPUEntityTypes()
	accelEntityTypes["ACCEL_SERIAL"] = model.PartialRemediationEntityType{
		Devices: []model.PartialRemediationDevice{{
			Driver: "accel.example.com", DeviceClasses: []string{"accel.example.com"}, EntityValueAttribute: "serial",
		}},
		ScopedActions: []string{"accel-reset"},
	}

	tests := []struct {
		name        string
		config      TomlConfig
		expectError bool
		errorSubstr string
		// noEntityTypes keeps PartialRemediationEntityTypes unset. Other cases get the chart default.
		noEntityTypes bool
	}{
		{
			name: "missing partialRemediationEntityTypes should be rejected",
			config: TomlConfig{
				Template:           Template{MountPath: tempDir},
				RemediationActions: map[string]MaintenanceResource{},
			},
			noEntityTypes: true,
			expectError:   true,
			errorSubstr:   "partialRemediationEntityTypes is missing",
		},
		{
			name: "invalid partialRemediationEntityTypes should be rejected",
			config: TomlConfig{
				Template:           Template{MountPath: tempDir},
				RemediationActions: map[string]MaintenanceResource{},
				PartialRemediationEntityTypes: model.PartialRemediationEntityTypes{
					"ACCEL_SERIAL": {ScopedActions: []string{"accel-reset"}},
				},
			},
			expectError: true,
			errorSubstr: "invalid partialRemediationEntityTypes: entity type ACCEL_SERIAL",
		},
		{
			name: "ImpactedEntityScope can name a configured entity type other than GPU_UUID",
			config: TomlConfig{
				Template: Template{MountPath: tempDir},
				RemediationActions: map[string]MaintenanceResource{
					"accel-reset": {
						TemplateFileName:    "template-a.yaml",
						Scope:               "Cluster",
						EquivalenceGroup:    "accel-reset",
						ImpactedEntityScope: "ACCEL_SERIAL",
					},
				},
				PartialRemediationEntityTypes: accelEntityTypes,
			},
			expectError: false,
		},
		{
			name: "GPU_UUID scope is rejected when the entity type is not configured",
			config: TomlConfig{
				Template: Template{MountPath: tempDir},
				RemediationActions: map[string]MaintenanceResource{
					"COMPONENT_RESET": {
						TemplateFileName:    "template-a.yaml",
						Scope:               "Cluster",
						EquivalenceGroup:    "reset",
						ImpactedEntityScope: "GPU_UUID",
					},
				},
				PartialRemediationEntityTypes: model.PartialRemediationEntityTypes{},
			},
			expectError: true,
			errorSubstr: "cannot use ImpactedEntityScope 'GPU_UUID': the entity type is not in partialRemediationEntityTypes",
		},
		{
			name: "empty template mountPath should be rejected",
			config: TomlConfig{
				Template:           Template{MountPath: ""},
				RemediationActions: map[string]MaintenanceResource{},
			},
			expectError: true,
			errorSubstr: "template mountPath must be non-empty",
		},
		{
			name: "negative maxRemediationAttempts should be rejected",
			config: TomlConfig{
				Template:               Template{MountPath: tempDir},
				MaxRemediationAttempts: -1,
				RemediationActions:     map[string]MaintenanceResource{},
			},
			expectError: true,
			errorSubstr: "maxRemediationAttempts must be non-negative",
		},
		{
			name: "escalation without a fleet limit should be rejected",
			config: TomlConfig{
				Template:           Template{MountPath: tempDir},
				Escalation:         Escalation{Enabled: true},
				RemediationActions: map[string]MaintenanceResource{},
			},
			expectError: true,
			errorSubstr: "escalation.maxConcurrentNodes must be at least 1",
		},
		{
			name: "zero maxRemediationAttempts should be accepted (cap disabled)",
			config: TomlConfig{
				Template:               Template{MountPath: tempDir},
				MaxRemediationAttempts: 0,
				RemediationActions: map[string]MaintenanceResource{
					"ACTION_A": {
						TemplateFileName: "template-a.yaml",
						Scope:            "Cluster",
						EquivalenceGroup: "restart",
					},
				},
			},
			expectError: false,
		},
		{
			name: "valid config with matching templates",
			config: TomlConfig{
				Template: Template{MountPath: tempDir},
				RemediationActions: map[string]MaintenanceResource{
					"ACTION_A": {
						TemplateFileName: "template-a.yaml",
						Scope:            "Cluster",
						EquivalenceGroup: "restart",
					},
					"COMPONENT_RESET": {
						TemplateFileName:             "template-b.yaml",
						Scope:                        "Namespaced",
						Namespace:                    "test-namespace",
						EquivalenceGroup:             "reset",
						SupersedingEquivalenceGroups: []string{"restart"},
						ImpactedEntityScope:          "GPU_UUID",
					},
				},
			},
			expectError: false,
		},
		{
			name: "missing template file reference",
			config: TomlConfig{
				Template: Template{MountPath: tempDir},
				RemediationActions: map[string]MaintenanceResource{
					"ACTION_A": {
						TemplateFileName: "missing-template.yaml",
						Scope:            "Cluster",
						EquivalenceGroup: "restart",
					},
				},
			},
			expectError: true,
			errorSubstr: "references template file 'missing-template.yaml' which does not exist",
		},
		{
			name: "invalid scope value",
			config: TomlConfig{
				Template: Template{MountPath: tempDir},
				RemediationActions: map[string]MaintenanceResource{
					"ACTION_A": {
						TemplateFileName: "template.yaml",
						Scope:            "Invalid",
						EquivalenceGroup: "restart",
					},
				},
			},
			expectError: true,
			errorSubstr: "invalid scope 'Invalid'",
		},
		{
			name: "namespaced scope without namespace",
			config: TomlConfig{
				Template: Template{MountPath: tempDir},
				RemediationActions: map[string]MaintenanceResource{
					"ACTION_A": {
						TemplateFileName: "template.yaml",
						Scope:            "Namespaced",
						Namespace:        "", // Missing namespace
						EquivalenceGroup: "restart",
					},
				},
			},
			expectError: true,
			errorSubstr: "is Namespaced but no namespace is specified",
		},
		{
			name: "empty template file reference should be rejected",
			config: TomlConfig{
				Template: Template{MountPath: tempDir},
				RemediationActions: map[string]MaintenanceResource{
					"ACTION_A": {
						TemplateFileName: "", // Empty should fail
						Scope:            "Cluster",
						EquivalenceGroup: "restart",
					},
				},
			},
			expectError: true,
			errorSubstr: "must have a non-empty templateFileName",
		},
		{
			name: "empty EquivalenceGroup should be rejected",
			config: TomlConfig{
				Template: Template{MountPath: tempDir},
				RemediationActions: map[string]MaintenanceResource{
					"ACTION_A": {
						TemplateFileName: "template-a.yaml",
						Scope:            "Cluster",
						EquivalenceGroup: "",
					},
				},
			},
			expectError: true,
			errorSubstr: "must have a non-empty EquivalenceGroup",
		},
		{
			name: "missing SupersedingEquivalenceGroup should be rejected",
			config: TomlConfig{
				Template: Template{MountPath: tempDir},
				RemediationActions: map[string]MaintenanceResource{
					"ACTION_A": {
						TemplateFileName:             "template-a.yaml",
						Scope:                        "Cluster",
						EquivalenceGroup:             "reset",
						SupersedingEquivalenceGroups: []string{"restart"},
					},
				},
			},
			expectError: true,
			errorSubstr: "must be defined in config",
		},
		{
			name: "SupersedingEquivalenceGroup cannot include the EquivalenceGroup",
			config: TomlConfig{
				Template: Template{MountPath: tempDir},
				RemediationActions: map[string]MaintenanceResource{
					"ACTION_A": {
						TemplateFileName: "template-a.yaml",
						Scope:            "Cluster",
						EquivalenceGroup: "restart",
					},
					"ACTION_B": {
						TemplateFileName:             "template-b.yaml",
						Scope:                        "Namespaced",
						Namespace:                    "test-namespace",
						EquivalenceGroup:             "reset",
						SupersedingEquivalenceGroups: []string{"restart", "reset"},
					},
				},
			},
			expectError: true,
			errorSubstr: "cannot include the EquivalenceGroup itself",
		},
		{
			name: "Non-supported ImpactedEntityScope should be rejected",
			config: TomlConfig{
				Template: Template{MountPath: tempDir},
				RemediationActions: map[string]MaintenanceResource{
					"COMPONENT_RESET": {
						TemplateFileName:    "template-a.yaml",
						Scope:               "Cluster",
						EquivalenceGroup:    "reset",
						ImpactedEntityScope: "PCI",
					},
				},
			},
			expectError: true,
			errorSubstr: "the entity type is not in partialRemediationEntityTypes",
		},
		{
			name: "SupersedingEquivalenceGroup cannot have an ImpactedEntityScope",
			config: TomlConfig{
				Template: Template{MountPath: tempDir},
				RemediationActions: map[string]MaintenanceResource{
					"COMPONENT_RESET": {
						TemplateFileName:    "template-b.yaml",
						Scope:               "Namespaced",
						Namespace:           "test-namespace",
						EquivalenceGroup:    "restart",
						ImpactedEntityScope: "GPU_UUID",
					},
					"ACTION_B": {
						TemplateFileName:             "template-a.yaml",
						Scope:                        "Cluster",
						EquivalenceGroup:             "reset",
						SupersedingEquivalenceGroups: []string{"restart"},
					},
				},
			},
			expectError: true,
			errorSubstr: "cannot have an ImpactedEntityScope defined",
		},
		{
			name: "SupersedingEquivalenceGroup cannot have an ImpactedEntityScope (COMPONENT_RESET)",
			config: TomlConfig{
				Template: Template{MountPath: tempDir},
				RemediationActions: map[string]MaintenanceResource{
					"RESTART_BM": {
						TemplateFileName:    "template-a.yaml",
						Scope:               "Cluster",
						EquivalenceGroup:    "restart",
						ImpactedEntityScope: "GPU_UUID",
					},
					"COMPONENT_RESET": {
						TemplateFileName:             "template-b.yaml",
						Scope:                        "Namespaced",
						Namespace:                    "test-namespace",
						EquivalenceGroup:             "reset",
						SupersedingEquivalenceGroups: []string{"restart"},
						ImpactedEntityScope:          "GPU_UUID",
					},
				},
			},
			expectError: true,
			errorSubstr: "built-in action 'RESTART_BM' cannot have an ImpactedEntityScope",
		},
		{
			name: "Built-in actions other than COMPONENT_RESET cannot have an ImpactedEntityScope",
			config: TomlConfig{
				Template: Template{MountPath: tempDir},
				RemediationActions: map[string]MaintenanceResource{
					"RESTART_VM": {
						TemplateFileName: "template-a.yaml",
						Scope:            "Cluster",
						EquivalenceGroup: "restart",
					},
					"RESTART_BM": {
						TemplateFileName:             "template-b.yaml",
						Scope:                        "Namespaced",
						Namespace:                    "test-namespace",
						EquivalenceGroup:             "reset",
						SupersedingEquivalenceGroups: []string{"restart"},
						ImpactedEntityScope:          "GPU_UUID",
					},
				},
			},
			expectError: true,
			errorSubstr: "built-in action 'RESTART_BM' cannot have an ImpactedEntityScope",
		},
		{
			name: "Custom actions can have an ImpactedEntityScope with valid entity type",
			config: TomlConfig{
				Template: Template{MountPath: tempDir},
				RemediationActions: map[string]MaintenanceResource{
					"RESTART_VM": {
						TemplateFileName: "template-a.yaml",
						Scope:            "Cluster",
						EquivalenceGroup: "restart",
					},
					"REPLACE_DISK": {
						TemplateFileName:             "template-b.yaml",
						Scope:                        "Namespaced",
						Namespace:                    "test-namespace",
						EquivalenceGroup:             "reset",
						SupersedingEquivalenceGroups: []string{"restart"},
						ImpactedEntityScope:          "GPU_UUID",
					},
				},
			},
			expectError: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.config.PartialRemediationEntityTypes == nil && !tt.noEntityTypes {
				tt.config.PartialRemediationEntityTypes = modeltest.GPUEntityTypes()
			}

			err := tt.config.Validate()

			if tt.expectError {
				if err == nil {
					t.Errorf("Expected validation error but got none")
					return
				}

				if !strings.Contains(err.Error(), tt.errorSubstr) {
					t.Errorf("Expected error to contain '%s' but got: %v", tt.errorSubstr, err)
				}
			} else {
				if err != nil {
					t.Errorf("Expected no validation error but got: %v", err)
				}
			}
		})
	}
}

// TestMaxRemediationAttemptsDecodesFromTOML guards the key's position in config.toml.
// maxRemediationAttempts is a top-level key, so it must appear before the first [section]
// header. Placed after one, TOML reads it as a sub-key of that section and the decoder
// silently leaves the field at 0, which looks configured but disables the cap.
func TestMaxRemediationAttemptsDecodesFromTOML(t *testing.T) {
	tests := []struct {
		name string
		toml string
		want int
	}{
		{
			name: "top-level key before any section is decoded",
			toml: "maxRemediationAttempts = 3\n\n[template]\nmountPath = \"/etc/config\"\n\n[updateRetry]\nmaxRetries = 5\n",
			want: 3,
		},
		{
			name: "key placed after a section header is swallowed by that section",
			toml: "[template]\nmountPath = \"/etc/config\"\n\n[updateRetry]\nmaxRetries = 5\nmaxRemediationAttempts = 3\n",
			want: 0,
		},
		{
			name: "absent key leaves the cap disabled",
			toml: "[template]\nmountPath = \"/etc/config\"\n",
			want: 0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.toml")
			if err := os.WriteFile(path, []byte(tt.toml), 0o600); err != nil {
				t.Fatalf("failed to write config: %v", err)
			}

			var cfg TomlConfig
			if _, err := toml.DecodeFile(path, &cfg); err != nil {
				t.Fatalf("failed to decode config: %v", err)
			}

			if cfg.MaxRemediationAttempts != tt.want {
				t.Errorf("MaxRemediationAttempts = %d, want %d", cfg.MaxRemediationAttempts, tt.want)
			}
		})
	}
}
