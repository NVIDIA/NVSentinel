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

package config

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nvidia/nvsentinel/lifecycle-manager/api/v1alpha1"
)

func TestValidateNewNodeValidation_GroupByLabel(t *testing.T) {
	tests := []struct {
		name         string
		groupByLabel string
		wantErr      bool
	}{
		{name: "unset", groupByLabel: ""},
		{name: "prefixed key", groupByLabel: "cloud.google.com/gce-topology-subblock"},
		{name: "unprefixed key", groupByLabel: "rack"},
		{name: "space", groupByLabel: "rack id", wantErr: true},
		{name: "two slashes", groupByLabel: "example.com/rack/id", wantErr: true},
		{name: "invalid prefix", groupByLabel: "Example_com/rack", wantErr: true},
		{name: "leading dash", groupByLabel: "-rack", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := &v1alpha1.ValidationConfiguration{
				Spec: v1alpha1.ValidationConfigurationSpec{
					NewNodeValidation: &v1alpha1.NewNodeValidationConfig{
						Condition:          "NewNodeValidationRequested",
						BatchPeriodSeconds: 600,
						NewNodeTests:       []string{"dcgm-diag-test"},
						GroupByLabel:       tt.groupByLabel,
					},
					Tests: map[string]v1alpha1.TestConfig{"dcgm-diag-test": {}},
				},
			}

			errs := validateNewNodeValidation(cfg)
			if !tt.wantErr {
				assert.Empty(t, errs)
				return
			}

			require.Len(t, errs, 1)
			assert.ErrorContains(t, errs[0], "spec.newNodeValidation.groupByLabel")
		})
	}
}
