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
	"fmt"
	"log"
	"os"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
)

const utilizationName = "fault_quarantine_breaker_utilization"

// breakerGauges returns the six breaker metrics by name.
func breakerGauges() map[string]*prometheus.GaugeVec {
	return map[string]*prometheus.GaugeVec{
		"fault_quarantine_breaker_state":                    FaultQuarantineBreakerState,
		utilizationName:                                     FaultQuarantineBreakerUtilization,
		"fault_quarantine_breaker_threshold_nodes":          FaultQuarantineBreakerThresholdNodes,
		"fault_quarantine_breaker_nodes":                    FaultQuarantineBreakerNodes,
		"fault_quarantine_breaker_cordoned_nodes":           FaultQuarantineBreakerCordonedNodes,
		"fault_quarantine_breaker_cordoned_threshold_nodes": FaultQuarantineBreakerCordonedThresholdNodes,
	}
}

// seriesAtStart has the series of each breaker metric as the package sets them at the
// start of the process. TestMain reads them before a test changes a metric.
var seriesAtStart = map[string]map[string]float64{}

func TestMain(m *testing.M) {
	for name, vec := range breakerGauges() {
		atStart, err := gaugeSeries(vec)
		if err != nil {
			log.Fatalf("Failed to read the series of %s at the start of the process: %v", name, err)
		}

		seriesAtStart[name] = atStart
	}

	os.Exit(m.Run())
}

// series returns every series of vec as "group/other label value" -> value.
func series(t *testing.T, vec *prometheus.GaugeVec) map[string]float64 {
	t.Helper()

	out, err := gaugeSeries(vec)
	require.NoError(t, err)

	return out
}

func gaugeSeries(vec *prometheus.GaugeVec) (map[string]float64, error) {
	ch := make(chan prometheus.Metric)

	go func() {
		vec.Collect(ch)
		close(ch)
	}()

	out := map[string]float64{}

	var firstErr error

	for m := range ch {
		pb := &dto.Metric{}
		if err := m.Write(pb); err != nil {
			// Read the channel to its end, so that the goroutine of Collect can return.
			if firstErr == nil {
				firstErr = fmt.Errorf("write metric: %w", err)
			}

			continue
		}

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

	return out, firstErr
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

func TestSetFaultQuarantineBreakerUtilizationAndNodes_TwoGroups_EachGroupHasOneSeries(t *testing.T) {
	FaultQuarantineBreakerUtilization.Reset()
	FaultQuarantineBreakerNodes.Reset()

	SetFaultQuarantineBreakerUtilization("default", 0.5)
	SetFaultQuarantineBreakerUtilization("lpu", 0.25)
	require.Equal(t, map[string]float64{"default/": 0.5, "lpu/": 0.25},
		series(t, FaultQuarantineBreakerUtilization))

	SetFaultQuarantineBreakerNodes("default", 64)
	SetFaultQuarantineBreakerNodes("lpu", 500)
	require.Equal(t, map[string]float64{"default/": 64, "lpu/": 500},
		series(t, FaultQuarantineBreakerNodes))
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
}

// The names and the labels of the breaker metrics are a public interface, because
// dashboards and alerts use them.
func TestBreakerMetrics_EachSetterCalled_HaveTheDocumentedNamesAndLabels(t *testing.T) {
	SetFaultQuarantineBreakerState("lpu", "CLOSED")
	SetFaultQuarantineBreakerUtilization("lpu", 0)
	SetFaultQuarantineBreakerThresholdNodes("lpu", 1, "maxNodes")
	SetFaultQuarantineBreakerNodes("lpu", 1)
	SetFaultQuarantineBreakerCordonedNodes("lpu", 1)
	SetFaultQuarantineBreakerCordonedThresholdNodes("lpu", 1, "maxCordonedNodes")

	want := map[string][]string{
		"fault_quarantine_breaker_state":                    {"group", "state"},
		"fault_quarantine_breaker_utilization":              {"group"},
		"fault_quarantine_breaker_threshold_nodes":          {"bound", "group"},
		"fault_quarantine_breaker_nodes":                    {"group"},
		"fault_quarantine_breaker_cordoned_nodes":           {"group"},
		"fault_quarantine_breaker_cordoned_threshold_nodes": {"bound", "group"},
	}

	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)

	got := map[string][]string{}

	for _, family := range families {
		if _, ok := want[family.GetName()]; !ok {
			continue
		}

		var labels []string
		for _, label := range family.GetMetric()[0].GetLabel() {
			labels = append(labels, label.GetName())
		}

		got[family.GetName()] = labels
	}

	require.Equal(t, want, got)
}

// Before the breaker metrics had a group label, the utilization was one gauge, so it had a
// series with the value 0 from the start of the process. A dashboard or an absent() alert
// can read that series.
func TestInit_ClusterBreakerUtilization_IsZeroFromStart(t *testing.T) {
	require.Equal(t, map[string]float64{"default/": 0}, seriesAtStart[utilizationName])
}

// No other breaker metric has a series at the start of the process. A series with the
// value 0 reads as a fact: a node count of 0 reads as a cluster with no managed node.
func TestInit_OtherBreakerMetrics_HaveNoSeriesFromStart(t *testing.T) {
	require.Len(t, seriesAtStart, 6)

	for name, atStart := range seriesAtStart {
		if name == utilizationName {
			continue
		}

		require.Empty(t, atStart, "%s has a series at the start of the process", name)
	}
}
