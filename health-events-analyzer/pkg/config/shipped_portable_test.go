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
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nvidia/nvsentinel/health-events-analyzer/pkg/config"
	"github.com/nvidia/nvsentinel/health-events-analyzer/pkg/config/configtest"
)

// TestShippedPortableRules_PairTheStageRules checks that portableConfig holds, for every stage rule of config,
// a portable rule of the same name, in the same order, that publishes the same derived event. The replay test
// in the reconciler package checks that each pair gives the same results.
func TestShippedPortableRules_PairTheStageRules(t *testing.T) {
	for _, source := range configSources(findRepoRoot(t)) {
		t.Run(source.name, func(t *testing.T) {
			stage := configtest.LoadValuesRules(t, source.path, "config")
			portable := configtest.LoadValuesRules(t, source.path, "portableConfig")

			require.Len(t, portable.Rules, len(stage.Rules))
			require.True(t, portable.AllPortable())
			require.NoError(t, portable.RequirePortable())

			for i, s := range stage.Rules {
				p := portable.Rules[i]

				assert.Equal(t, s.Name, p.Name)
				assert.Equal(t, s.Description, p.Description, s.Name)
				assert.Equal(t, s.RecommendedAction, p.RecommendedAction, s.Name)
				assert.Equal(t, s.Message, p.Message, s.Name)
				assert.Equal(t, s.ProcessingStrategy, p.ProcessingStrategy, s.Name)
				assert.Equal(t, s.Recovery, p.Recovery, s.Name)
			}
		})
	}
}

// TestTiltPortableRules_MatchTheChartRules checks that values-tilt.yaml, which the E2E tests run, holds the
// portable default rules with test thresholds: the same rules, publishing the same derived events as the chart.
func TestTiltPortableRules_MatchTheChartRules(t *testing.T) {
	root := filepath.Join(findRepoRoot(t), "distros", "kubernetes", "nvsentinel")
	chart := configtest.LoadValuesRules(t, filepath.Join(root, "charts", "health-events-analyzer", "values.yaml"),
		"portableConfig")
	tilt := configtest.LoadValuesRules(t, filepath.Join(root, "values-tilt.yaml"), "portableConfig")

	require.Len(t, tilt.Rules, len(chart.Rules))
	require.NoError(t, tilt.RequirePortable())

	byName := make(map[string]config.HealthEventsAnalyzerRule, len(tilt.Rules))
	for _, rule := range tilt.Rules {
		byName[rule.Name] = rule
	}

	for _, c := range chart.Rules {
		got, ok := byName[c.Name]
		require.True(t, ok, "values-tilt.yaml has no rule %s", c.Name)

		assert.Equal(t, c.RecommendedAction, got.RecommendedAction, c.Name)
		assert.Equal(t, c.Message, got.Message, c.Name)
		assert.Equal(t, c.ProcessingStrategy, got.ProcessingStrategy, c.Name)
	}
}
