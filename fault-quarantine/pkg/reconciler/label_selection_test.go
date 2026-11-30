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

package reconciler

import (
	"context"
	"testing"

	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/config"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/metrics"
	"github.com/stretchr/testify/assert"
)

// TestUpdateUncordonMetrics_ValidationGate_CountsOnlyFQRemovals checks deferred label cleanup metrics.
func TestUpdateUncordonMetrics_ValidationGate_CountsOnlyFQRemovals(t *testing.T) {
	for _, tt := range []struct {
		name       string
		validation bool
		dryRun     bool
		want       float64
	}{
		{name: "FQ removes labels", want: 1},
		{name: "LM will remove labels", validation: true},
		{name: "dry run", dryRun: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			key := "example.com/fault-" + generateShortTestID()
			r := &Reconciler{config: ReconcilerConfig{DryRun: tt.dryRun}}
			before := getCounterVecValue(t, metrics.LabelsRemoved, key)
			r.updateUncordonMetrics(context.Background(), "metrics-"+generateShortTestID(), nil,
				[]config.Label{{Key: key, Value: "active"}}, false, tt.validation)
			assert.Equal(t, before+tt.want, getCounterVecValue(t, metrics.LabelsRemoved, key))
		})
	}
}

// TestBuildUncordonLabelsToRemove_ValidationHandoff_RetainsRuleLabels checks both cleanup paths.
func TestBuildUncordonLabelsToRemove_ValidationHandoff_RetainsRuleLabels(t *testing.T) {
	r := &Reconciler{cordonedByLabelKey: "cordoned-by"}
	labels := []config.Label{{Key: "example.com/fault", Value: "active"}}
	assert.Contains(t, r.buildUncordonLabelsToRemove(labels, false), "example.com/fault")
	assert.NotContains(t, r.buildUncordonLabelsToRemove(labels, true), "example.com/fault")
	assert.NotContains(t, r.buildUncordonLabelsToRemove(labels, true), "cordoned-by")
}

func TestSelectRuleLabelUsesPriorityThenConfigurationOrder(t *testing.T) {
	selected := map[string]selectedLabel{}

	selectRuleLabel(selected, config.Label{Key: "nvidia.com/gpu-fault", Value: "first"}, 10, 0)
	selectRuleLabel(selected, config.Label{Key: "nvidia.com/gpu-fault", Value: "lower"}, 5, 2)
	assert.Equal(t, "first", selected["nvidia.com/gpu-fault"].Value)

	selectRuleLabel(selected, config.Label{Key: "nvidia.com/gpu-fault", Value: "higher"}, 20, 1)
	assert.Equal(t, "higher", selected["nvidia.com/gpu-fault"].Value)

	selectRuleLabel(selected, config.Label{Key: "nvidia.com/gpu-fault", Value: "later"}, 20, 3)
	assert.Equal(t, "later", selected["nvidia.com/gpu-fault"].Value)
}
