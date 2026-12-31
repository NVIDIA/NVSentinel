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
	"fmt"
	"time"

	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/breaker"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/config"
)

// Limits converts the limit keys of a circuitBreaker configuration block to the breaker
// configuration. It fills only the window and the bounds.
func Limits(cb config.CircuitBreaker) (breaker.Config, error) {
	window, err := time.ParseDuration(cb.Duration)
	if err != nil {
		return breaker.Config{}, fmt.Errorf("invalid circuit breaker duration %q: %w", cb.Duration, err)
	}

	return breaker.Config{
		Window:                    window,
		TripPercentage:            float64(cb.Percentage),
		TripMaxNodes:              cb.MaxNodes,
		TripMaxCordonedNodes:      cb.MaxCordonedNodes,
		TripMaxCordonedPercentage: float64(cb.MaxCordonedPercentage),
		StandingFloor:             cb.StandingFloor,
	}, nil
}

// UnplacedLimits returns the window and the bounds of the fallback breaker, with the
// defaults for each omitted key. The default window is the window of the cluster breaker.
func UnplacedLimits(cfg config.TomlConfig) (breaker.Config, error) {
	unplaced := config.UnplacedCircuitBreaker{}
	if cfg.UnplacedCircuitBreaker != nil {
		unplaced = *cfg.UnplacedCircuitBreaker
	}

	duration := unplaced.Duration
	if duration == "" {
		duration = cfg.CircuitBreaker.Duration
	}

	window, err := time.ParseDuration(duration)
	if err != nil {
		return breaker.Config{}, fmt.Errorf("%s: invalid duration %q: %w", unplacedKey, duration, err)
	}

	maxNodes := defaultUnplacedMaxNodes
	if unplaced.MaxNodes != nil {
		maxNodes = *unplaced.MaxNodes
	}

	return breaker.Config{
		Window:               window,
		TripMaxNodes:         maxNodes,
		TripMaxCordonedNodes: unplaced.MaxCordonedNodes,
	}, nil
}
