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
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/metrics"
)

// newRoleBreaker builds a breaker that counts totalNodes nodes.
func newRoleBreaker(t *testing.T, totalNodes int, configure func(*Config)) (CircuitBreaker, *fakeClient) {
	t.Helper()

	client := newFakeClient(totalNodes, 0)

	cfg := Config{
		Window:             time.Minute,
		K8sClient:          client,
		ConfigMapName:      "circuit-breaker",
		ConfigMapNamespace: "default",
	}
	configure(&cfg)

	// The other tests read the series of the default breaker only.
	t.Cleanup(resetBreakerGauges)

	b, err := NewSlidingWindowBreaker(context.Background(), cfg)
	require.NoError(t, err)

	return b, client
}

func resetBreakerGauges() {
	metrics.FaultQuarantineBreakerState.Reset()
	metrics.FaultQuarantineBreakerUtilization.Reset()
	metrics.FaultQuarantineBreakerThresholdNodes.Reset()
	metrics.FaultQuarantineBreakerNodes.Reset()
	metrics.FaultQuarantineBreakerCordonedNodes.Reset()
	metrics.FaultQuarantineBreakerCordonedThresholdNodes.Reset()
}

// cordonNodes records a quarantine of node-0 to node-(n-1). A node counts one time in the
// window, so a second call with a larger n adds only the new nodes.
func cordonNodes(b CircuitBreaker, n int) {
	for i := range n {
		b.AddCordonEvent(fmt.Sprintf("node-%d", i))
	}
}

func requireTripped(t *testing.T, b CircuitBreaker, want bool, msg string) {
	t.Helper()

	tripped, err := b.IsTripped(context.Background())
	require.NoError(t, err)
	require.Equal(t, want, tripped, msg)
}

func clusterManagedNodes(n int) func(context.Context) (int, error) {
	return func(context.Context) (int, error) { return n, nil }
}

func TestNewSlidingWindowBreaker_RoleNotValid_ReturnsError(t *testing.T) {
	tests := []struct {
		name      string
		configure func(*Config)
		wantErr   string
	}{
		{
			name: "the fallback breaker has a window percentage bound",
			configure: func(c *Config) {
				c.role = roleUnplaced
				c.TripPercentage = 50
			},
			wantErr: "no percentage bounds",
		},
		{
			name: "the fallback breaker has a standing percentage bound",
			configure: func(c *Config) {
				c.role = roleUnplaced
				c.TripMaxCordonedPercentage = 50
			},
			wantErr: "no percentage bounds",
		},
		{
			name: "a node group has a standing percentage bound above 100",
			configure: func(c *Config) {
				c.role = roleNodeGroup
				c.TripMaxCordonedPercentage = 150
			},
			wantErr: "must not be more than 100",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := Config{Window: time.Minute, TripMaxNodes: 5, K8sClient: newFakeClient(1, 0)}
			tt.configure(&cfg)

			_, err := NewSlidingWindowBreaker(context.Background(), cfg)
			require.ErrorContains(t, err, tt.wantErr)
		})
	}
}

// A node group with no nodes has no node count to compute a limit from, so it does not
// trip. The entries stay in its window, and they count again when the group has nodes.
func TestIsTripped_NodeGroupWithNoNodes_StaysClosed(t *testing.T) {
	b, client := newRoleBreaker(t, 0, func(c *Config) {
		c.Group = "lpu"
		c.role = roleNodeGroup
		c.TripPercentage = 50
		c.TripMaxNodes = 2
		c.TripMaxCordonedNodes = 2
	})
	client.cordoned = 3

	cordonNodes(b, 3)

	metrics.FaultQuarantineBreakerState.Reset()
	metrics.FaultQuarantineBreakerUtilization.Reset()
	metrics.FaultQuarantineBreakerThresholdNodes.Reset()

	requireTripped(t, b, false, "a group with no nodes does not trip")
	assert.Equal(t, map[string]float64{string(StateClosed): 1}, breakerStateSeries(t))
	assert.Len(t, collectMetrics(metrics.FaultQuarantineBreakerUtilization.Collect), 1,
		"the group reports a utilization of 0, and not no series")
	assert.Zero(t, getGaugeValue(t, metrics.FaultQuarantineBreakerUtilization.WithLabelValues("lpu")))
	assert.Equal(t, map[string]float64{"": 0}, gaugeSeries(t, metrics.FaultQuarantineBreakerThresholdNodes),
		"no window threshold applies to a group with no nodes")

	client.total = 5
	client.cordoned = 0

	requireTripped(t, b, true, "3 entries reach maxNodes 2 when the group has nodes again")
}

// The standing gauges of a node group must not keep the values of the last check that had
// nodes: an alert that compares them would then report a group that has no node.
func TestIsTripped_NodeGroupLosesItsNodes_ReportsNoStaleStandingGauges(t *testing.T) {
	tests := []struct {
		name      string
		standing  func(c *Config)
		wantBound Bound
	}{
		{"a node count", func(c *Config) { c.TripMaxCordonedNodes = 8 }, boundMaxCordonedNodes},
		{"a percentage", func(c *Config) { c.TripMaxCordonedPercentage = 40 }, boundMaxCordonedPercentage},
		{"no standing bound", func(*Config) {}, boundNone},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b, client := newRoleBreaker(t, 20, func(c *Config) {
				c.Group = "lpu"
				c.role = roleNodeGroup
				c.TripMaxNodes = 5
				tt.standing(c)
			})
			client.cordoned = 3

			metrics.FaultQuarantineBreakerCordonedNodes.Reset()
			metrics.FaultQuarantineBreakerCordonedThresholdNodes.Reset()

			requireTripped(t, b, false, "3 quarantined nodes are below the standing threshold of 8")

			if tt.wantBound == boundNone {
				client.total = 0

				requireTripped(t, b, false, "a group with no nodes does not trip")
				assert.Empty(t, collectMetrics(metrics.FaultQuarantineBreakerCordonedNodes.Collect))
				assert.Empty(t, collectMetrics(metrics.FaultQuarantineBreakerCordonedThresholdNodes.Collect))

				return
			}

			standing := map[string]float64{string(tt.wantBound): 8}
			require.Equal(t, float64(3),
				getGaugeValue(t, metrics.FaultQuarantineBreakerCordonedNodes.WithLabelValues("lpu")))
			require.Equal(t, standing, gaugeSeries(t, metrics.FaultQuarantineBreakerCordonedThresholdNodes))

			client.total = 0

			requireTripped(t, b, false, "a group with no nodes does not trip")
			assert.Zero(t, getGaugeValue(t, metrics.FaultQuarantineBreakerCordonedNodes.WithLabelValues("lpu")))
			assert.Empty(t, collectMetrics(metrics.FaultQuarantineBreakerCordonedThresholdNodes.Collect),
				"no standing threshold applies to a group with no nodes")

			client.total = 20
			client.cordoned = 4

			requireTripped(t, b, false, "4 quarantined nodes are below the standing threshold of 8")
			assert.Equal(t, float64(4),
				getGaugeValue(t, metrics.FaultQuarantineBreakerCordonedNodes.WithLabelValues("lpu")))
			assert.Equal(t, standing, gaugeSeries(t, metrics.FaultQuarantineBreakerCordonedThresholdNodes))
		})
	}
}

// When node groups are set, a threshold that would be 1 is 2. The bound label keeps the
// name of the bound that gave the value.
func TestIsTripped_ThresholdOfOneWithNodeGroups_UsesTwo(t *testing.T) {
	tests := []struct {
		name       string
		totalNodes int
		configure  func(*Config)
		standing   bool
		wantBound  Bound
	}{
		{
			name:       "a window percentage of a node group",
			totalNodes: 4,
			configure: func(c *Config) {
				c.role = roleNodeGroup
				c.TripPercentage = 25
			},
			wantBound: boundPercentage,
		},
		{
			name:       "the cap of a node group with one node",
			totalNodes: 1,
			configure: func(c *Config) {
				c.role = roleNodeGroup
				c.TripMaxNodes = 5
			},
			wantBound: boundFleetSize,
		},
		{
			name:       "a window percentage of the cluster breaker",
			totalNodes: 2,
			configure: func(c *Config) {
				c.role = roleClusterWithGroups
				c.clusterManagedNodes = clusterManagedNodes(2)
				c.TripPercentage = 50
			},
			wantBound: boundPercentage,
		},
		{
			name:       "the cap of the cluster breaker with one node",
			totalNodes: 1,
			configure: func(c *Config) {
				c.role = roleClusterWithGroups
				c.clusterManagedNodes = clusterManagedNodes(1)
				c.TripMaxNodes = 5
			},
			wantBound: boundFleetSize,
		},
		{
			name: "maxNodes of the fallback breaker",
			configure: func(c *Config) {
				c.role = roleUnplaced
				c.TripMaxNodes = 1
			},
			wantBound: boundMaxNodes,
		},
		{
			name:       "a standing percentage of the cluster breaker",
			totalNodes: 4,
			configure: func(c *Config) {
				c.role = roleClusterWithGroups
				c.clusterManagedNodes = clusterManagedNodes(4)
				c.TripMaxCordonedPercentage = 25
			},
			standing:  true,
			wantBound: boundMaxCordonedPercentage,
		},
		{
			name:       "a standing percentage of a node group",
			totalNodes: 4,
			configure: func(c *Config) {
				c.role = roleNodeGroup
				c.TripMaxCordonedPercentage = 25
			},
			standing:  true,
			wantBound: boundMaxCordonedPercentage,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b, client := newRoleBreaker(t, tt.totalNodes, func(c *Config) {
				c.Group = "lpu"
				tt.configure(c)
			})

			gauge := metrics.FaultQuarantineBreakerThresholdNodes
			if tt.standing {
				gauge = metrics.FaultQuarantineBreakerCordonedThresholdNodes
			}

			gauge.Reset()
			metrics.FaultQuarantineBreakerThresholdNodes.Reset()

			// One quarantine, in the window or as a standing count.
			if tt.standing {
				client.cordoned = 1
			} else {
				cordonNodes(b, 1)
			}

			requireTripped(t, b, false, "the bound gives 1, and the lowest threshold is 2")
			assert.Equal(t, map[string]float64{string(tt.wantBound): 2}, gaugeSeries(t, gauge))

			if tt.standing {
				assert.Equal(t, map[string]float64{"": 0},
					gaugeSeries(t, metrics.FaultQuarantineBreakerThresholdNodes),
					"the rule does not apply to a breaker with no window bound")

				client.cordoned = 2
			} else {
				cordonNodes(b, 2)
			}

			requireTripped(t, b, true, "the second quarantine reaches the threshold of 2")
		})
	}
}

// warnRecorder keeps the value of the "kind" attribute of each record at WARN level.
type warnRecorder struct {
	kinds *[]string
}

func (r warnRecorder) Enabled(context.Context, slog.Level) bool { return true }

func (r warnRecorder) WithAttrs([]slog.Attr) slog.Handler { return r }

func (r warnRecorder) WithGroup(string) slog.Handler { return r }

func (r warnRecorder) Handle(_ context.Context, record slog.Record) error {
	if record.Level != slog.LevelWarn {
		return nil
	}

	record.Attrs(func(a slog.Attr) bool {
		if a.Key == "kind" {
			*r.kinds = append(*r.kinds, a.Value.String())
		}

		return true
	})

	return nil
}

// recordWarnings makes the default logger keep each warning until the end of the test.
func recordWarnings(t *testing.T) warnRecorder {
	t.Helper()

	recorder := warnRecorder{kinds: &[]string{}}

	previous := slog.Default()
	slog.SetDefault(slog.New(recorder))
	t.Cleanup(func() { slog.SetDefault(previous) })

	return recorder
}

// The warning is logged when the rule starts to apply to a threshold, and not again while
// the rule still applies.
func TestIsTripped_ThresholdOfOneWithNodeGroups_WarnsWhenTheRuleStarts(t *testing.T) {
	warnings := recordWarnings(t)

	b, client := newRoleBreaker(t, 4, func(c *Config) {
		c.role = roleNodeGroup
		c.TripPercentage = 25
		c.TripMaxCordonedPercentage = 25
	})

	for range 3 {
		requireTripped(t, b, false, "no node is quarantined")
	}

	assert.Equal(t, []string{"window", "standing"}, *warnings.kinds, "one warning for each threshold while the rule applies")

	client.total = 40

	requireTripped(t, b, false, "25% of 40 nodes is 10: the rule does not apply")
	assert.Len(t, *warnings.kinds, 2)

	client.total = 4

	requireTripped(t, b, false, "no node is quarantined")
	assert.Equal(t, []string{"window", "standing", "window", "standing"}, *warnings.kinds, "the rule applies again")
}

// With node groups and no node of the cluster that matches the managed node label, one
// quarantine in the window of the cluster breaker trips it, as with no node groups. The
// lowest threshold does not apply to this rule.
func TestIsTripped_ClusterWithGroupsAndNoManagedNodes_TripsOnCordon(t *testing.T) {
	b, _ := newRoleBreaker(t, 0, func(c *Config) {
		c.role = roleClusterWithGroups
		c.clusterManagedNodes = clusterManagedNodes(0)
		c.TripPercentage = 50
		c.TripMaxNodes = 10
	})

	metrics.FaultQuarantineBreakerThresholdNodes.Reset()
	cordonNodes(b, 1)

	requireTripped(t, b, true, "no managed node is counted and a node is quarantined")
	assert.Equal(t, map[string]float64{string(boundNoGPUNodes): 1},
		gaugeSeries(t, metrics.FaultQuarantineBreakerThresholdNodes))
}

// With node groups, the cluster breaker can cover no node by design: nodes of the cluster
// match the managed node label, and each of them is in a group. A percentage is then not a
// bound, and the absolute bounds apply with no cap.
func TestIsTripped_ClusterWithGroupsCoversNoNode_AppliesAbsoluteBounds(t *testing.T) {
	tests := []struct {
		name      string
		configure func(*Config)
		cordons   int
		cordoned  int
		want      bool
		wantBound Bound
	}{
		{
			name: "percentages only are no bound",
			configure: func(c *Config) {
				c.TripPercentage = 50
				c.TripMaxCordonedPercentage = 50
			},
			wantBound: boundNone,
		},
		{
			name: "below maxNodes",
			configure: func(c *Config) {
				c.TripPercentage = 50
				c.TripMaxNodes = 3
			},
			cordons:   2,
			wantBound: boundMaxNodes,
		},
		{
			name: "maxNodes reached",
			configure: func(c *Config) {
				c.TripPercentage = 50
				c.TripMaxNodes = 3
			},
			cordons:   3,
			want:      true,
			wantBound: boundMaxNodes,
		},
		{
			name: "maxCordonedNodes reached",
			configure: func(c *Config) {
				c.TripMaxNodes = 10
				c.TripMaxCordonedPercentage = 50
				c.TripMaxCordonedNodes = 4
			},
			cordoned:  4,
			want:      true,
			wantBound: boundMaxCordonedNodes,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b, client := newRoleBreaker(t, 0, func(c *Config) {
				c.role = roleClusterWithGroups
				c.clusterManagedNodes = clusterManagedNodes(8)
				tt.configure(c)
			})
			client.cordoned = tt.cordoned

			cordonNodes(b, tt.cordons)
			metrics.SetFaultQuarantineBreakerUtilization(DefaultGroup, 0.3)

			requireTripped(t, b, tt.want, "the rule for a cluster with no managed nodes does not apply")
			assert.Zero(t, getGaugeValue(t, metrics.FaultQuarantineBreakerUtilization.WithLabelValues(DefaultGroup)),
				"a breaker with no nodes reports a utilization of 0")

			if tt.wantBound != boundNone {
				_, ok := gaugeSeries(t, metrics.FaultQuarantineBreakerThresholdNodes)[string(tt.wantBound)]
				assert.True(t, ok, "the threshold gauge names the bound %s", tt.wantBound)
			}
		})
	}
}

func TestIsTripped_ClusterManagedNodeCountFails_ReturnsError(t *testing.T) {
	b, _ := newRoleBreaker(t, 0, func(c *Config) {
		c.role = roleClusterWithGroups
		c.clusterManagedNodes = func(context.Context) (int, error) {
			return 0, errors.New("node informer cache not synced yet")
		}
		c.TripMaxNodes = 10
	})

	tripped, err := b.IsTripped(context.Background())
	require.ErrorContains(t, err, "managed node count of the cluster")
	require.False(t, tripped)
}

// The bounds of the fallback breaker have no cap. It usually has very few nodes, and a cap
// at that number would trip it at the first quarantine. An entry in its window counts
// until it expires, also when the breaker counts no node: the rule for a cluster with no
// managed nodes does not apply. It reports no utilization, because it has no percentage
// bound.
func TestIsTripped_FallbackBreaker_AppliesAbsoluteBoundsWithNoCap(t *testing.T) {
	for _, totalNodes := range []int{1, 0} {
		t.Run(fmt.Sprintf("%d nodes", totalNodes), func(t *testing.T) {
			b, _ := newRoleBreaker(t, totalNodes, func(c *Config) {
				c.Group = UnplacedGroup
				c.role = roleUnplaced
				c.TripMaxNodes = 2
			})

			metrics.FaultQuarantineBreakerUtilization.Reset()
			metrics.FaultQuarantineBreakerThresholdNodes.Reset()
			cordonNodes(b, 1)

			requireTripped(t, b, false, "one quarantine is below maxNodes 2")
			assert.Empty(t, collectMetrics(metrics.FaultQuarantineBreakerUtilization.Collect))

			cordonNodes(b, 2)

			requireTripped(t, b, true, "a second quarantine in the same window reaches maxNodes 2")
			assert.Equal(t, map[string]float64{string(boundMaxNodes): 2},
				gaugeSeries(t, metrics.FaultQuarantineBreakerThresholdNodes))
		})
	}
}
