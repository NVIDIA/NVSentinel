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

package breaker

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"

	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/metrics"
)

// groupFixture is a cluster with the node groups "lpu" and "gpu", the fallback breaker,
// and the cluster breaker. The window bound is 2 for "lpu", 4 for "gpu", 2 for the
// fallback breaker, and 3 for the cluster breaker.
type groupFixture struct {
	mu       sync.Mutex
	client   *fakeClient
	groupOf  map[string]string
	totals   map[string]int
	cordoned map[string]int
	countErr error
	// afterCount runs after each read of the counts of a group. A test uses it to change
	// the counts between two reads.
	afterCount func(group string)

	cluster  Config
	groups   []GroupSpec
	unplaced Config
}

func newGroupFixture(t *testing.T) *groupFixture {
	t.Helper()

	// The other tests read the series of the default breaker only.
	t.Cleanup(resetBreakerGauges)

	return &groupFixture{
		// The client gives the managed node count of the full cluster.
		client:   newFakeClient(40, 0),
		groupOf:  map[string]string{},
		totals:   map[string]int{DefaultGroup: 10, "lpu": 20, "gpu": 30},
		cordoned: map[string]int{},
		cluster:  Config{Window: time.Minute, TripMaxNodes: 3},
		groups: []GroupSpec{
			{Name: "lpu", Config: Config{Window: time.Minute, TripMaxNodes: 2}},
			{Name: "gpu", Config: Config{Window: time.Minute, TripMaxNodes: 4}},
		},
		unplaced: Config{Window: time.Minute, TripMaxNodes: 2},
	}
}

// lookup returns the breaker of a node. A node that the test did not place is in no group.
func (f *groupFixture) lookup(node string) string {
	f.mu.Lock()
	defer f.mu.Unlock()

	if group, ok := f.groupOf[node]; ok {
		return group
	}

	return DefaultGroup
}

func (f *groupFixture) counts(group string) (int, int, error) {
	f.mu.Lock()
	total, cordoned, err, afterCount := f.totals[group], f.cordoned[group], f.countErr, f.afterCount
	f.mu.Unlock()

	if afterCount != nil {
		afterCount(group)
	}

	return total, cordoned, err
}

func (f *groupFixture) place(group string, nodes ...string) {
	f.mu.Lock()
	defer f.mu.Unlock()

	for _, node := range nodes {
		f.groupOf[node] = group
	}
}

func (f *groupFixture) setCounts(group string, total, cordoned int) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.totals[group], f.cordoned[group] = total, cordoned
}

func (f *groupFixture) build(t *testing.T) GroupedCircuitBreaker {
	t.Helper()

	b, err := f.newBreaker()
	require.NoError(t, err)

	return b
}

// newBreaker calls NewGroupedBreaker with the configuration of the fixture.
func (f *groupFixture) newBreaker() (GroupedCircuitBreaker, error) {
	cluster := f.cluster
	cluster.K8sClient = f.client
	cluster.ConfigMapName = "circuit-breaker"
	cluster.ConfigMapNamespace = "default"

	return NewGroupedBreaker(context.Background(), cluster, f.groups, f.unplaced, f.lookup, f.counts, f.client)
}

// quarantine places the nodes in group and records a quarantine of each.
func (f *groupFixture) quarantine(b CircuitBreaker, group string, nodes ...string) {
	f.place(group, nodes...)

	for _, node := range nodes {
		b.AddCordonEvent(node)
	}
}

func (f *groupFixture) trippedBy(t *testing.T) string {
	t.Helper()

	value, _ := f.client.key("trippedBy")

	return value
}

// stateSeries returns the state that each breaker reports.
func stateSeries(t *testing.T) map[string]float64 {
	t.Helper()

	series := map[string]float64{}

	for _, m := range collectMetrics(metrics.FaultQuarantineBreakerState.Collect) {
		pb := &dto.Metric{}
		require.NoError(t, m.Write(pb))

		labels := map[string]string{}
		for _, label := range pb.GetLabel() {
			labels[label.GetName()] = label.GetValue()
		}

		series["group="+labels["group"]+",state="+labels["state"]] = pb.GetGauge().GetValue()
	}

	return series
}

// allClosed is the state series of the fixture with no trip.
func allClosed() map[string]float64 {
	return map[string]float64{
		"group=lpu,state=CLOSED":      1,
		"group=gpu,state=CLOSED":      1,
		"group=unplaced,state=CLOSED": 1,
		"group=default,state=CLOSED":  1,
	}
}

// oneTripped is the state series of the fixture when the breaker with the given name
// reports the trip.
func oneTripped(name string) map[string]float64 {
	series := allClosed()
	delete(series, "group="+name+",state=CLOSED")
	series["group="+name+",state=TRIPPED"] = 1

	return series
}

// Each row is one way to reach, or not to reach, a bound of one breaker. want is the
// trippedBy key after the steps, or empty when no breaker trips.
func TestIsTripped_GroupedBreaker_TripsByTheBoundsOfTheBreakerThatCountsTheNode(t *testing.T) {
	tests := []struct {
		name      string
		configure func(f *groupFixture)
		steps     func(t *testing.T, f *groupFixture, b CircuitBreaker)
		want      string
	}{
		{
			name: "a burst in a node group reaches maxNodes of the group",
			steps: func(t *testing.T, f *groupFixture, b CircuitBreaker) {
				f.quarantine(b, "lpu", "lpu-1")
				requireTripped(t, b, false, "one quarantine is below maxNodes 2 of the group")
				f.quarantine(b, "lpu", "lpu-2")
			},
			want: "lpu/maxNodes",
		},
		{
			// Three quarantines in "gpu" are below its bound of 4. They would reach the bound
			// of the cluster breaker (3) and of "lpu" (2) if those counted them.
			name: "quarantines in a node group do not count for the other breakers",
			steps: func(_ *testing.T, f *groupFixture, b CircuitBreaker) {
				f.quarantine(b, "gpu", "gpu-1", "gpu-2", "gpu-3")
				f.quarantine(b, DefaultGroup, "other-1", "other-2")
			},
		},
		{
			name: "a burst on nodes in no group reaches maxNodes of the cluster breaker",
			steps: func(_ *testing.T, f *groupFixture, b CircuitBreaker) {
				f.quarantine(b, DefaultGroup, "other-1", "other-2", "other-3")
			},
			want: "default/maxNodes",
		},
		{
			name: "the standing bound of a node group uses the counts of the group",
			configure: func(f *groupFixture) {
				f.groups[0].Config.TripMaxCordonedNodes = 5
				f.cluster.TripMaxCordonedNodes = 5
			},
			steps: func(t *testing.T, f *groupFixture, b CircuitBreaker) {
				f.setCounts("gpu", 30, 9)
				requireTripped(t, b, false, "the quarantined nodes of a different group do not count")
				f.setCounts("lpu", 3, 3)
				requireTripped(t, b, false, "the standing bound of a node group has no cap at its node count")
				f.setCounts("lpu", 20, 5)
			},
			want: "lpu/maxCordonedNodes",
		},
		{
			// The quarantine of bad-1 is in no other window: each other breaker stays below
			// its bound.
			name: "the fallback breaker counts a node with a placement error",
			steps: func(t *testing.T, f *groupFixture, b CircuitBreaker) {
				f.quarantine(b, UnplacedGroup, "bad-1")
				f.quarantine(b, "lpu", "lpu-1")
				f.quarantine(b, DefaultGroup, "other-1", "other-2")
				requireTripped(t, b, false, "the fallback breaker counts the node, and no other breaker does")
				f.quarantine(b, UnplacedGroup, "bad-2")
			},
			want: "unplaced/maxNodes",
		},
		{
			name:      "the standing bound of the fallback breaker",
			configure: func(f *groupFixture) { f.unplaced.TripMaxCordonedNodes = 4 },
			steps: func(_ *testing.T, f *groupFixture, _ CircuitBreaker) {
				f.setCounts(UnplacedGroup, 4, 4)
			},
			want: "unplaced/maxCordonedNodes",
		},
		{
			// Each quarantine must count in one breaker.
			name: "the fallback breaker counts a node whose breaker is not in the configuration",
			steps: func(t *testing.T, f *groupFixture, b CircuitBreaker) {
				f.quarantine(b, "ghost", "n-1")
				requireTripped(t, b, false, "one quarantine is below maxNodes 2 of the fallback breaker")
				f.quarantine(b, "ghost", "n-2")
			},
			want: "unplaced/maxNodes",
		},
		{
			name: "the window bound comes before the standing bound of the same breaker",
			configure: func(f *groupFixture) {
				f.groups[0].Config.TripMaxCordonedNodes = 5
			},
			steps: func(_ *testing.T, f *groupFixture, b CircuitBreaker) {
				f.setCounts("lpu", 20, 5)
				f.quarantine(b, "lpu", "lpu-1", "lpu-2")
			},
			want: "lpu/maxNodes",
		},
		{
			name:      "fleetSize names a window bound that the node count of the group limits",
			configure: func(f *groupFixture) { f.groups[1].Config.TripMaxNodes = 10 },
			steps: func(_ *testing.T, f *groupFixture, b CircuitBreaker) {
				f.setCounts("gpu", 3, 0)
				f.quarantine(b, "gpu", "gpu-1", "gpu-2", "gpu-3")
			},
			want: "gpu/fleetSize",
		},
		{
			name: "a window entry stays in its breaker when the node moves to a different group",
			steps: func(_ *testing.T, f *groupFixture, b CircuitBreaker) {
				f.quarantine(b, "lpu", "node-1")
				f.place(DefaultGroup, "node-1")
				f.quarantine(b, "lpu", "node-2")
			},
			want: "lpu/maxNodes",
		},
		{
			// groups is empty.
			name:      "with no node group the cluster breaker counts each node",
			configure: func(f *groupFixture) { f.groups = nil },
			steps: func(_ *testing.T, f *groupFixture, b CircuitBreaker) {
				f.quarantine(b, DefaultGroup, "other-1", "other-2", "other-3")
			},
			want: "default/maxNodes",
		},
		{
			name: "with no managed node in the cluster, one quarantine of a node in no group trips",
			configure: func(f *groupFixture) {
				f.client.setCounts(0, 0)
				f.setCounts(DefaultGroup, 0, 0)
			},
			steps: func(t *testing.T, f *groupFixture, b CircuitBreaker) {
				f.quarantine(b, "lpu", "lpu-1")
				requireTripped(t, b, false, "a quarantine in a node group does not use the managed node label")
				f.quarantine(b, DefaultGroup, "other-1")
			},
			want: "default/noGPUNodes",
		},
		{
			name:      "with each managed node in a group, the cluster breaker applies its absolute bound",
			configure: func(f *groupFixture) { f.setCounts(DefaultGroup, 0, 0) },
			steps: func(t *testing.T, f *groupFixture, b CircuitBreaker) {
				f.quarantine(b, DefaultGroup, "other-1", "other-2")
				requireTripped(t, b, false, "two quarantines are below maxNodes 3 of the cluster breaker")
				f.quarantine(b, DefaultGroup, "other-3")
			},
			want: "default/maxNodes",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newGroupFixture(t)
			if tt.configure != nil {
				tt.configure(f)
			}

			b := f.build(t)
			tt.steps(t, f, b)

			requireTripped(t, b, tt.want != "", "")
			require.Equal(t, tt.want, f.trippedBy(t))
		})
	}
}

// If more than one breaker has reached a bound at the same check, trippedBy names the
// first one in the order of membership, then the fallback breaker, with the cluster
// breaker last.
func TestIsTripped_GroupedBreakerMoreThanOneBreakerReachesABound_TripsInTheOrderOfMembership(t *testing.T) {
	cases := []struct {
		name    string
		reached []string
		want    string
	}{
		{"a node group before the cluster breaker", []string{DefaultGroup, "gpu"}, "gpu/maxNodes"},
		{"the first node group in the order of membership", []string{"gpu", "lpu"}, "lpu/maxNodes"},
		{"a node group before the fallback breaker", []string{UnplacedGroup, "gpu"}, "gpu/maxNodes"},
		{"the fallback breaker before the cluster breaker", []string{DefaultGroup, UnplacedGroup}, "unplaced/maxNodes"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newGroupFixture(t)
			b := f.build(t)

			// Each breaker gets enough quarantines for the highest window bound, 4.
			for _, group := range tc.reached {
				for i := range 4 {
					f.quarantine(b, group, fmt.Sprintf("%s-%d", group, i))
				}
			}

			requireTripped(t, b, true, "")
			require.Equal(t, tc.want, f.trippedBy(t))
		})
	}
}

// A trip writes status and trippedBy in one ConfigMap update, so a write that fails cannot
// leave a trip with no cause. Only the breaker that tripped reports TRIPPED: the other
// breakers keep CLOSED, although the event stream is halted for all nodes.
func TestIsTripped_GroupedBreakerTrips_WritesOneUpdateAndOnlyThatBreakerReportsTripped(t *testing.T) {
	metrics.FaultQuarantineBreakerState.Reset()

	f := newGroupFixture(t)
	b := f.build(t)

	require.Equal(t, allClosed(), stateSeries(t), "each breaker reports its state from the start")

	f.quarantine(b, "lpu", "lpu-1", "lpu-2")
	requireTripped(t, b, true, "two quarantines reach maxNodes 2 of the group")
	require.Equal(t, StateTripped, b.CurrentState())
	require.Equal(t, oneTripped("lpu"), stateSeries(t))

	// Later checks find the same trip and write nothing.
	requireTripped(t, b, true, "")
	requireTripped(t, b, true, "")

	f.client.mu.Lock()
	defer f.client.mu.Unlock()

	require.Equal(t, 1, f.client.tripWrites)
	require.Zero(t, f.client.stateWrites, "no separate write of status")
	require.Equal(t, "TRIPPED", f.client.data["status"])
	require.Equal(t, "lpu/maxNodes", f.client.data["trippedBy"])
}

func TestIsTripped_GroupedBreakerCountError_ReturnsError(t *testing.T) {
	f := newGroupFixture(t)
	b := f.build(t)

	f.mu.Lock()
	f.countErr = errors.New("cache not synced")
	f.mu.Unlock()

	tripped, err := b.IsTripped(context.Background())
	require.Error(t, err)
	require.False(t, tripped)
	require.ErrorContains(t, err, `"lpu"`)
}

func TestIsTripped_GroupedBreakerCountsChangeDuringACheck_UsesOneReadOfTheCounts(t *testing.T) {
	f := newGroupFixture(t)
	f.groups[0].Config.TripMaxCordonedPercentage = 50
	f.setCounts("lpu", 4, 0)

	// The group grows after the first read of its counts. Each of the two states is below
	// 50 percent: 0 of 4, and 3 of 40.
	var grow sync.Once

	f.afterCount = func(group string) {
		if group == "lpu" {
			grow.Do(func() { f.setCounts("lpu", 40, 3) })
		}
	}

	b := f.build(t)

	requireTripped(t, b, false, "the threshold of 4 nodes is not compared with the count of 40 nodes")
	requireTripped(t, b, false, "3 of 40 nodes is below the bound")

	f.setCounts("lpu", 40, 20)
	requireTripped(t, b, true, "20 of 40 nodes reaches the bound")
	require.Equal(t, "lpu/maxCordonedPercentage", f.trippedBy(t))
}

func TestGroupClient_ContextWithNoCounts_ReadsTheCounts(t *testing.T) {
	f := newGroupFixture(t)
	f.setCounts("lpu", 20, 5)

	client := &groupClient{group: "lpu", counts: f.counts}

	total, err := client.GetTotalNodes(context.Background())
	require.NoError(t, err)
	require.Equal(t, 20, total)

	cordoned, err := client.GetCordonedNodes(context.Background())
	require.NoError(t, err)
	require.Equal(t, 5, cordoned)
}

func TestIsTripped_GroupedBreakerTripWriteFails_StaysTrippedAndWritesAgain(t *testing.T) {
	f := newGroupFixture(t)
	b := f.build(t)

	f.client.mu.Lock()
	f.client.failTripWrites = 1
	f.client.mu.Unlock()

	f.quarantine(b, "lpu", "lpu-1", "lpu-2")

	tripped, err := b.IsTripped(context.Background())
	require.True(t, tripped, "the breaker is tripped in memory when the write fails")
	require.ErrorIs(t, err, ErrTripNotRecorded, "the error tells the caller that the next check writes again")
	require.ErrorContains(t, err, "write failed")

	status, _ := f.client.key("status")
	require.Equal(t, "CLOSED", status, "the failed write left no part of the trip in the ConfigMap")
	require.Empty(t, f.trippedBy(t))

	requireTripped(t, b, true, "the next check writes the trip again")

	status, _ = f.client.key("status")
	require.Equal(t, "TRIPPED", status)
	require.Equal(t, "lpu/maxNodes", f.trippedBy(t))
}

// After a restart while tripped, the breaker that trippedBy names reports TRIPPED. A
// TRIPPED status with no trippedBy means that an operator or an older version set it. The
// cluster breaker then reports it, so that an alert on its state still matches. The same
// applies when the key names a group that is not in the configuration.
func TestNewGroupedBreaker_TrippedAtStartup_RestoresTheTripAndItsSeries(t *testing.T) {
	tests := []struct {
		name      string
		trippedBy string
		reporting string
	}{
		{"the key names a node group", "lpu/maxNodes", "lpu"},
		{"no key", "", DefaultGroup},
		{"the key names a group that is not in the configuration", "removed/maxNodes", DefaultGroup},
		{"the name of the node group has a /", "team/lpu/maxNodes", "team/lpu"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			metrics.FaultQuarantineBreakerState.Reset()

			f := newGroupFixture(t)
			f.client.data["status"] = string(StateTripped)

			wantSeries := oneTripped(tt.reporting)

			if tt.reporting == "team/lpu" {
				f.groups[0].Name = tt.reporting
				delete(wantSeries, "group=lpu,state=CLOSED")
			}

			if tt.trippedBy != "" {
				f.client.data["trippedBy"] = tt.trippedBy
			}

			b := f.build(t)

			require.Equal(t, StateTripped, b.CurrentState())
			requireTripped(t, b, true, "the trip is restored with no evaluation")
			require.Equal(t, wantSeries, stateSeries(t))
			require.Equal(t, tt.trippedBy, f.trippedBy(t), "startup does not change the key while the status is TRIPPED")
			require.Zero(t, f.client.tripWrites, "a restored trip is in the ConfigMap already")
		})
	}
}

func TestNewGroupedBreaker_ClosedAtStartup_RemovesAStaleTrippedBy(t *testing.T) {
	f := newGroupFixture(t)
	f.client.data["status"] = string(StateClosed)
	f.client.data["trippedBy"] = "lpu/maxNodes"
	b := f.build(t)

	require.Equal(t, StateClosed, b.CurrentState())

	_, exists := f.client.key("trippedBy")
	require.False(t, exists)
}

// A status that startup cannot read is possibly TRIPPED. To start as CLOSED would let
// fault-quarantine continue after a trip.
func TestNewGroupedBreaker_StatusReadFails_ReturnsError(t *testing.T) {
	f := newGroupFixture(t)
	f.client.data["status"] = string(StateTripped)
	f.client.data["trippedBy"] = "lpu/maxNodes"
	f.client.failNextRead = true

	_, err := f.newBreaker()
	require.ErrorContains(t, err, "error reading circuit breaker state")
	require.Equal(t, "lpu/maxNodes", f.trippedBy(t), "a read that fails must not remove the cause of a trip")
}

// During a rolling update, a different pod can record a trip while this pod starts. The
// removal of a stale key and the test of status are one update, and the read of status
// comes after it. So a trip that the other pod records after the removal halts this pod
// also, and keeps its cause.
func TestNewGroupedBreaker_OtherPodRecordsATripAfterTheStaleKeyIsRemoved_RestoresTheTrip(t *testing.T) {
	metrics.FaultQuarantineBreakerState.Reset()

	f := newGroupFixture(t)
	f.client.data["status"] = string(StateClosed)
	f.client.data["trippedBy"] = "lpu/maxNodes"
	f.client.afterStaleClear = func(data map[string]string) {
		data["status"] = string(StateTripped)
		data["trippedBy"] = "gpu/percentage"
	}

	b := f.build(t)

	require.Equal(t, StateTripped, b.CurrentState(), "the ConfigMap has a trip, so this pod must halt")
	requireTripped(t, b, true, "")
	require.Equal(t, "gpu/percentage", f.trippedBy(t))

	require.Equal(t, oneTripped("gpu"), stateSeries(t))

	f.client.mu.Lock()
	defer f.client.mu.Unlock()

	require.Zero(t, f.client.tripWrites, "a restored trip is in the ConfigMap already")
}

// ForceState sets the one state of the breakers. No breaker reached a bound, so the
// ConfigMap has no trippedBy, and the cluster breaker reports a TRIPPED state.
func TestForceState_GroupedBreaker_WritesTheStateAndRemovesTrippedBy(t *testing.T) {
	tests := []struct {
		name           string
		state          State
		tripWriteFails bool
		wantSeries     map[string]float64
	}{
		{"CLOSED closes each breaker", StateClosed, false, allClosed()},
		{"TRIPPED is reported by the cluster breaker", StateTripped, false, oneTripped(DefaultGroup)},
		{"TRIPPED drops a trip that is not yet written", StateTripped, true, oneTripped(DefaultGroup)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			metrics.FaultQuarantineBreakerState.Reset()

			f := newGroupFixture(t)
			b := f.build(t)

			f.quarantine(b, "lpu", "lpu-1", "lpu-2")

			if tt.tripWriteFails {
				f.client.mu.Lock()
				f.client.failTripWrites = 1
				f.client.mu.Unlock()

				_, err := b.IsTripped(context.Background())
				require.ErrorIs(t, err, ErrTripNotRecorded)
			} else {
				requireTripped(t, b, true, "two quarantines reach maxNodes 2 of the group")
				require.Equal(t, "lpu/maxNodes", f.trippedBy(t))
			}

			require.NoError(t, b.ForceState(context.Background(), tt.state))
			require.Equal(t, tt.state, b.CurrentState())

			if tt.state == StateTripped {
				requireTripped(t, b, true, "a check after a forced TRIPPED writes no trip")
			}

			status, _ := f.client.key("status")
			require.Equal(t, string(tt.state), status)

			_, exists := f.client.key("trippedBy")
			require.False(t, exists, "a state that is set by hand has no cause of a trip")
			require.Equal(t, tt.wantSeries, stateSeries(t))
		})
	}
}

// The first trip wins. A check that runs at the same time and finds a second breaker at
// its bound does not change the cause.
func TestTrip_SecondBreakerReachesABoundAfterATrip_KeepsTheFirstCause(t *testing.T) {
	f := newGroupFixture(t)
	g := f.build(t).(*groupedBreaker)

	require.NoError(t, g.trip(context.Background(), "lpu", boundMaxNodes))
	require.NoError(t, g.trip(context.Background(), "gpu", boundMaxNodes))

	require.Equal(t, "lpu/maxNodes", f.trippedBy(t))
	require.Equal(t, 1, f.client.tripWrites)
}

// Checks that run at the same time find the same trip: there is one write.
func TestIsTripped_GroupedBreakerConcurrentChecks_RecordOneTrip(t *testing.T) {
	f := newGroupFixture(t)
	b := f.build(t)

	// Two breakers are at their bound before the checks start.
	f.quarantine(b, "lpu", "lpu-1", "lpu-2")
	f.quarantine(b, "gpu", "gpu-1", "gpu-2", "gpu-3", "gpu-4")

	var wg sync.WaitGroup

	for worker := range 8 {
		wg.Add(1)

		go func() {
			defer wg.Done()

			for i := range 20 {
				f.quarantine(b, DefaultGroup, fmt.Sprintf("other-%d-%d", worker, i))

				tripped, err := b.IsTripped(context.Background())
				if err != nil || !tripped {
					t.Errorf("IsTripped: tripped %v, error %v", tripped, err)
				}
			}
		}()
	}

	wg.Wait()

	require.Equal(t, StateTripped, b.CurrentState())
	require.Equal(t, "lpu/maxNodes", f.trippedBy(t), "the first breaker in the order of membership")
	require.Equal(t, 1, f.client.tripWrites)
}

func TestSetCursorMode_GroupedBreaker_UsesTheSharedConfigMap(t *testing.T) {
	ctx := context.Background()
	f := newGroupFixture(t)
	b := f.build(t)

	require.NoError(t, b.SetCursorMode(ctx, CursorModeCreate))

	mode, err := b.GetCursorMode(ctx)
	require.NoError(t, err)
	require.Equal(t, CursorModeCreate, mode)

	cursor, _ := f.client.key("cursor")
	require.Equal(t, string(CursorModeCreate), cursor)
}

func TestNewGroupedBreaker_InputNotValid_ReturnsError(t *testing.T) {
	ctx := context.Background()
	f := newGroupFixture(t)
	cluster := Config{Window: time.Minute, TripMaxNodes: 3, K8sClient: f.client}
	lpu := GroupSpec{Name: "lpu", Config: Config{Window: time.Minute, TripMaxNodes: 2}}

	_, err := NewGroupedBreaker(ctx, cluster, []GroupSpec{lpu}, f.unplaced, nil, f.counts, f.client)
	require.Error(t, err, "no lookup")

	_, err = NewGroupedBreaker(ctx, cluster, []GroupSpec{lpu, lpu}, f.unplaced, f.lookup, f.counts, f.client)
	require.ErrorContains(t, err, "more than one time")

	for _, reserved := range []string{DefaultGroup, UnplacedGroup, ""} {
		bad := GroupSpec{Name: reserved, Config: lpu.Config}
		_, err = NewGroupedBreaker(ctx, cluster, []GroupSpec{bad}, f.unplaced, f.lookup, f.counts, f.client)
		require.Error(t, err, "the name %q is not a node group name", reserved)
	}

	noBound := GroupSpec{Name: "lpu", Config: Config{Window: time.Minute}}
	_, err = NewGroupedBreaker(ctx, cluster, []GroupSpec{noBound}, f.unplaced, f.lookup, f.counts, f.client)
	require.ErrorContains(t, err, `"lpu"`)
}

// The cluster breaker forgets the window entries of deleted nodes when the caller reports
// that the last node of the full cluster that matches the managed node label is deleted.
func TestForgetDeletedNodes_GroupedBreaker_ForgetsInTheClusterBreaker(t *testing.T) {
	ctx := context.Background()
	f := newGroupFixture(t)
	b := f.build(t)

	f.quarantine(b, DefaultGroup, "gone-1", "gone-2")
	f.quarantine(b, "lpu", "lpu-gone")

	f.client.mu.Lock()
	f.client.deleted = map[string]bool{"gone-1": true, "gone-2": true, "lpu-gone": true}
	f.client.mu.Unlock()

	require.NoError(t, b.ForgetDeletedNodes(ctx))

	f.quarantine(b, DefaultGroup, "here-1", "here-2")
	requireTripped(t, b, false, "the two deleted nodes are forgotten, so two more do not reach maxNodes 3")

	f.quarantine(b, "lpu", "lpu-1")
	requireTripped(t, b, true, "the node group keeps the entry of its deleted node")
	require.Equal(t, "lpu/maxNodes", f.trippedBy(t))
}

// A node group forgets the window entries of its deleted nodes when the last node of the
// group is deleted.
func TestForgetDeletedNodesOfGroup_DeletedNodes_ForgetsTheirWindowEntries(t *testing.T) {
	ctx := context.Background()
	f := newGroupFixture(t)
	b := f.build(t)

	f.quarantine(b, "lpu", "lpu-gone", "lpu-moved")
	f.quarantine(b, DefaultGroup, "gone-1", "gone-2")
	f.quarantine(b, UnplacedGroup, "bad-gone")

	f.client.mu.Lock()
	f.client.deleted = map[string]bool{"lpu-gone": true, "gone-1": true, "gone-2": true, "bad-gone": true}
	f.client.mu.Unlock()

	require.NoError(t, b.ForgetDeletedNodesOfGroup(ctx, "lpu"))

	// With the entry of lpu-gone forgotten, the count is below maxNodes 2.
	requireTripped(t, b, false, "one entry is left in the window of the group")

	// The fallback breaker forgets nothing.
	require.NoError(t, b.ForgetDeletedNodesOfGroup(ctx, UnplacedGroup))
	require.NoError(t, b.ForgetDeletedNodesOfGroup(ctx, DefaultGroup))
	require.NoError(t, b.ForgetDeletedNodesOfGroup(ctx, "no-such-group"))

	f.quarantine(b, UnplacedGroup, "bad-1")
	requireTripped(t, b, true, "an entry of the fallback breaker counts until it expires, also after the node is deleted")
	require.Equal(t, "unplaced/maxNodes", f.trippedBy(t))
}
