// Copyright (c) 2026, NVIDIA CORPORATION.  All rights reserved.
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

package config_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nvidia/nvsentinel/health-events-analyzer/pkg/config"
)

func TestLoadTomlConfig_RuleMatchedEntityTypes(t *testing.T) {
	tests := []struct {
		name    string
		toml    string
		label   []string // entity types that must be labels
		ignore  []string // entity types that must not be labels
		wantErr string
	}{
		{
			name:   "unset uses the default types",
			toml:   "ruleMatchedEntityMetricEnabled = true\n",
			label:  []string{"PCI", "GPU", "nvlink", "NICPort", "NVSwitch"},
			ignore: []string{"GPU_UUID", "REG0", "ACCEL"},
		},
		{
			name:   "configured types replace the default",
			toml:   "ruleMatchedEntityTypes = [\"PCI\", \"ACCEL\"]\n",
			label:  []string{"pci", "Accel"},
			ignore: []string{"GPU", "GPC"},
		},
		{name: "empty type", toml: "ruleMatchedEntityTypes = [\"PCI\", \" \"]\n", wantErr: "empty entity type"},
		{name: "duplicate type", toml: "ruleMatchedEntityTypes = [\"GPU\", \"gpu\"]\n", wantErr: "twice"},
		{name: "GPU UUID", toml: "ruleMatchedEntityTypes = [\"GPU_UUID\"]\n", wantErr: "cannot list GPU_UUID"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := config.LoadTomlConfig(writeTOML(t, tc.toml))
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)

				return
			}

			require.NoError(t, err)

			for _, entityType := range tc.label {
				assert.True(t, cfg.MetricEntityType(entityType), entityType)
			}

			for _, entityType := range tc.ignore {
				assert.False(t, cfg.MetricEntityType(entityType), entityType)
			}
		})
	}
}
