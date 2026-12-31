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

package metrics

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
)

// series returns every series of vec as "group/other label value" -> value.
func series(t *testing.T, vec *prometheus.GaugeVec) map[string]float64 {
	t.Helper()

	ch := make(chan prometheus.Metric)

	go func() {
		vec.Collect(ch)
		close(ch)
	}()

	out := map[string]float64{}

	for m := range ch {
		pb := &dto.Metric{}
		require.NoError(t, m.Write(pb))

		group, other := "", ""

		for _, label := range pb.GetLabel() {
			if label.GetName() == "group" {
				group = label.GetValue()
			} else {
				other = label.GetValue()
			}
		}

		out[group+"/"+other] = pb.GetGauge().GetValue()
	}

	return out
}

func TestSetFaultQuarantineBreakerState_TwoGroups_EachGroupKeepsOneSeries(t *testing.T) {
	FaultQuarantineBreakerState.Reset()

	SetFaultQuarantineBreakerState("default", "CLOSED")
	SetFaultQuarantineBreakerState("lpu", "TRIPPED")
	require.Equal(t, map[string]float64{"default/CLOSED": 1, "lpu/TRIPPED": 1},
		series(t, FaultQuarantineBreakerState))

	// A change of state for one group replaces the series of that group only.
	SetFaultQuarantineBreakerState("lpu", "CLOSED")
	require.Equal(t, map[string]float64{"default/CLOSED": 1, "lpu/CLOSED": 1},
		series(t, FaultQuarantineBreakerState))

	SetFaultQuarantineBreakerState("default", "TRIPPED")
	require.Equal(t, map[string]float64{"default/TRIPPED": 1, "lpu/CLOSED": 1},
		series(t, FaultQuarantineBreakerState))
}

func TestSetFaultQuarantineBreakerThresholdNodes_TwoGroups_EachGroupKeepsOneSeries(t *testing.T) {
	FaultQuarantineBreakerThresholdNodes.Reset()

	SetFaultQuarantineBreakerThresholdNodes("default", 5, "maxNodes")
	SetFaultQuarantineBreakerThresholdNodes("lpu", 3, "percentage")
	require.Equal(t, map[string]float64{"default/maxNodes": 5, "lpu/percentage": 3},
		series(t, FaultQuarantineBreakerThresholdNodes))

	// A change of the binding bound for one group leaves no stale series for that group,
	// and it does not remove the series of the other group.
	SetFaultQuarantineBreakerThresholdNodes("lpu", 2, "maxNodes")
	require.Equal(t, map[string]float64{"default/maxNodes": 5, "lpu/maxNodes": 2},
		series(t, FaultQuarantineBreakerThresholdNodes))
}

// The standing count and the standing threshold of each breaker show how near the breaker
// is to its standing bound before a trip.
func TestSetFaultQuarantineBreakerCordonedGauges_TwoGroups_EachGroupKeepsOneSeries(t *testing.T) {
	FaultQuarantineBreakerCordonedNodes.Reset()
	FaultQuarantineBreakerCordonedThresholdNodes.Reset()

	SetFaultQuarantineBreakerCordonedNodes("default", 7)
	SetFaultQuarantineBreakerCordonedNodes("lpu", 2)
	require.Equal(t, map[string]float64{"default/": 7, "lpu/": 2},
		series(t, FaultQuarantineBreakerCordonedNodes))

	SetFaultQuarantineBreakerCordonedThresholdNodes("default", 20, "maxCordonedNodes")
	SetFaultQuarantineBreakerCordonedThresholdNodes("lpu", 5, "maxCordonedPercentage")
	require.Equal(t, map[string]float64{"default/maxCordonedNodes": 20, "lpu/maxCordonedPercentage": 5},
		series(t, FaultQuarantineBreakerCordonedThresholdNodes))

	// A change of the binding bound for one group leaves no stale series for that group,
	// and it does not remove the series of the other group.
	SetFaultQuarantineBreakerCordonedThresholdNodes("lpu", 4, "maxCordonedNodes")
	require.Equal(t, map[string]float64{"default/maxCordonedNodes": 20, "lpu/maxCordonedNodes": 4},
		series(t, FaultQuarantineBreakerCordonedThresholdNodes))

	// The delete removes the series of one group only.
	DeleteFaultQuarantineBreakerCordonedThresholdNodes("lpu")
	require.Equal(t, map[string]float64{"default/maxCordonedNodes": 20},
		series(t, FaultQuarantineBreakerCordonedThresholdNodes))
}

// Before the breaker metrics had a group label, the utilization was one gauge, so it had a
// series with the value 0 from the start of the process. A dashboard or an absent() alert
// can read that series. No test in this package sets the utilization.
func TestInit_ClusterBreakerUtilization_IsZeroFromStart(t *testing.T) {
	require.Equal(t, map[string]float64{"default/": 0}, series(t, FaultQuarantineBreakerUtilization))
}
