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

package nodegroup

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/breaker"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/config"
)

func TestLimits_AllKeysSet_ReturnsEachBound(t *testing.T) {
	limits, err := Limits(config.CircuitBreaker{
		Percentage: 25, MaxNodes: 5, MaxCordonedNodes: 20, MaxCordonedPercentage: 40, StandingFloor: 2, Duration: "15m",
	})
	require.NoError(t, err)

	assert.Equal(t, breaker.Config{
		Window:                    15 * time.Minute,
		TripPercentage:            25,
		TripMaxNodes:              5,
		TripMaxCordonedNodes:      20,
		TripMaxCordonedPercentage: 40,
		StandingFloor:             2,
	}, limits)
}

func TestUnplacedLimits_NoKeys_ReturnsTheDefaults(t *testing.T) {
	limits, err := UnplacedLimits(clusterConfig())
	require.NoError(t, err)

	assert.Equal(t, 2, limits.TripMaxNodes)
	assert.Equal(t, 0, limits.TripMaxCordonedNodes)
	assert.Equal(t, 5*time.Minute, limits.Window, "the default window is the window of the cluster breaker")
	assert.Zero(t, limits.TripPercentage)
	assert.Zero(t, limits.TripMaxCordonedPercentage)
}

func TestUnplacedLimits_KeysSet_ReturnsTheirValues(t *testing.T) {
	limits, err := UnplacedLimits(clusterConfig(func(c *config.TomlConfig) {
		c.UnplacedCircuitBreaker = &config.UnplacedCircuitBreaker{
			MaxNodes: intPtr(3), MaxCordonedNodes: 6, Duration: "10m",
		}
	}))
	require.NoError(t, err)

	assert.Equal(t, 3, limits.TripMaxNodes)
	assert.Equal(t, 6, limits.TripMaxCordonedNodes)
	assert.Equal(t, 10*time.Minute, limits.Window)
}

func TestUnplacedLimits_NoDurationInTheConfiguration_ReturnsError(t *testing.T) {
	_, err := UnplacedLimits(clusterConfig(func(c *config.TomlConfig) { c.CircuitBreaker.Duration = "" }))

	require.ErrorContains(t, err, "unplacedCircuitBreaker: invalid duration")
}
