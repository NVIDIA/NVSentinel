// Copyright (c) 2025, NVIDIA CORPORATION.  All rights reserved.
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

// Package breaker implements a sliding window circuit breaker for fault quarantine.
// It prevents excessive node cordoning that could destabilize Kubernetes clusters
// by tracking cordon events over time and blocking further operations when thresholds are exceeded.
//
// The implementation uses a ring buffer to efficiently track events within a sliding time window,
// providing predictable performance and memory usage regardless of cluster activity levels.
package breaker

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"slices"
	"time"

	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/metrics"
)

// nodeCountResult is the result label on the get_total_nodes duration metric.
type nodeCountResult string

const (
	nodeCountSuccess nodeCountResult = "success"
	nodeCountError   nodeCountResult = "error"
)

// NewSlidingWindowBreaker creates a new sliding window circuit breaker for fault quarantine.
// It prevents cordoning more than a specified percentage of nodes within a time window.
// The breaker uses a ring buffer with 1-second granularity to track unique cordoned nodes.
func NewSlidingWindowBreaker(ctx context.Context, cfg Config) (CircuitBreaker, error) {
	b, err := newWindowBreaker(cfg)
	if err != nil {
		return nil, err
	}

	err = cfg.K8sClient.EnsureCircuitBreakerConfigMap(ctx, cfg.ConfigMapName, cfg.ConfigMapNamespace, StateClosed)
	if err != nil {
		slog.ErrorContext(ctx, "Error ensuring circuit breaker config map", "error", err)
		return nil, fmt.Errorf("error ensuring circuit breaker config map: %w", err)
	}

	state, err := cfg.K8sClient.ReadCircuitBreakerState(ctx, cfg.ConfigMapName, cfg.ConfigMapNamespace)
	if err == nil {
		if state == StateClosed || state == StateTripped {
			b.state = state
		}
	}

	// A restored trip returns from IsTripped before any evaluation, so report the
	// state now or a latched breaker exports no series at all.
	metrics.SetFaultQuarantineBreakerState(b.group(), string(b.state))

	return b, nil
}

// newWindowBreaker validates the limits and builds the sliding window. It does not read or
// write the ConfigMap: the grouped breaker keeps one state for all its breakers.
func newWindowBreaker(cfg Config) (*slidingWindowBreaker, error) {
	if err := cfg.validateBounds(); err != nil {
		return nil, fmt.Errorf("validate circuit breaker bounds: %w", err)
	}

	// One bucket per second of the window: a non-positive window makes zero or a negative bucket count,
	// which panics when the ring buffer is allocated or indexed on the first cordon event.
	if cfg.Window <= 0 {
		return nil, fmt.Errorf("circuit breaker window must be a positive duration, got %s", cfg.Window)
	}

	if err := cfg.validateRole(); err != nil {
		return nil, fmt.Errorf("validate circuit breaker role: %w", err)
	}

	numBuckets := int((cfg.Window + time.Second - 1) / time.Second)
	b := &slidingWindowBreaker{
		cfg:          cfg,
		bucketSize:   time.Second,
		buckets:      make([]int, numBuckets),
		startTime:    time.Now(),
		state:        StateClosed,
		nodeToIndex:  make(map[string]int),
		indexToNodes: make(map[int]map[string]bool),

		lowestApplies: make(map[thresholdKind]bool),
	}

	// Initialize indexToNodes for all buckets
	for i := range numBuckets {
		b.indexToNodes[i] = make(map[string]bool)
	}

	return b, nil
}

// slideWindowToCurrentTimeLocked advances the ring buffer to the current time by shifting buckets.
// This method must be called with the mutex locked. It calculates elapsed time since
// the last update and shifts the ring buffer accordingly, clearing old buckets and node mappings.
func (b *slidingWindowBreaker) slideWindow(now time.Time) {
	elapsed := now.Sub(b.startTime)
	if elapsed <= 0 {
		return
	}

	steps := int(elapsed / b.bucketSize)
	if steps >= len(b.buckets) {
		// If we've elapsed more than the entire window, clear everything
		for i := range b.buckets {
			b.buckets[i] = 0
		}

		clear(b.nodeToIndex)

		for i := range b.indexToNodes {
			clear(b.indexToNodes[i])
		}

		b.startTime = now.Truncate(b.bucketSize)

		return
	}

	for range steps {
		// Clean up node mappings for the bucket being shifted out (bucket 0)
		if expiredNodes, ok := b.indexToNodes[0]; ok {
			for nodeName := range expiredNodes {
				delete(b.nodeToIndex, nodeName)
			}
		}

		// Shift ring buffer by one bucket
		copy(b.buckets, b.buckets[1:])
		b.buckets[len(b.buckets)-1] = 0

		// Shift node mappings
		for i := range len(b.indexToNodes) - 1 {
			b.indexToNodes[i] = b.indexToNodes[i+1]
		}

		b.indexToNodes[len(b.indexToNodes)-1] = make(map[string]bool)

		// Update all node indices (decrement by 1)
		for nodeName, index := range b.nodeToIndex {
			b.nodeToIndex[nodeName] = index - 1
		}

		b.startTime = b.startTime.Add(b.bucketSize)
	}
}

// AddCordonEvent records a new node cordoning event in the sliding window.
// It advances the ring buffer to the current time and tracks the node uniquely
// within the sliding window. This method is thread-safe.
func (b *slidingWindowBreaker) AddCordonEvent(nodeName string) {
	b.mu.Lock()
	defer b.mu.Unlock()

	now := time.Now()
	b.slideWindow(now)

	currentBucketIndex := len(b.buckets) - 1

	// Check if this node was already cordoned in the current window
	if oldIndex, exists := b.nodeToIndex[nodeName]; exists {
		// Node was already cordoned in this window, remove from old bucket
		if oldBucketNodes, ok := b.indexToNodes[oldIndex]; ok {
			delete(oldBucketNodes, nodeName)

			b.buckets[oldIndex]--
		}
	}

	slog.Debug("Adding node to current bucket",
		"node", nodeName,
		"bucket", currentBucketIndex)
	// Add node to current bucket
	b.nodeToIndex[nodeName] = currentBucketIndex
	b.indexToNodes[currentBucketIndex][nodeName] = true
	b.buckets[currentBucketIndex]++
}

// ForgetDeletedNodes removes the cordons of nodes that are no longer in the cluster from the
// sliding window. It is called when the last managed node is deleted, so the managed nodes
// that come back start with a full budget. Cordons of nodes that still exist stay, so a managed
// node label that does not match the quarantined nodes still trips the breaker. This method is thread-safe.
func (b *slidingWindowBreaker) ForgetDeletedNodes(ctx context.Context) error {
	b.mu.Lock()
	recentCordonedNodes := slices.Collect(maps.Keys(b.nodeToIndex))
	b.mu.Unlock()

	for _, name := range recentCordonedNodes {
		exists, err := b.cfg.K8sClient.NodeExists(ctx, name)
		if err != nil {
			return fmt.Errorf("failed to check whether node %s exists: %w", name, err)
		}

		if !exists {
			b.forgetNode(name)
		}
	}

	return nil
}

// forgetNode removes a node's cordon from the sliding window. A node that is not in the window
// is ignored.
func (b *slidingWindowBreaker) forgetNode(nodeName string) {
	b.mu.Lock()
	defer b.mu.Unlock()

	index, exists := b.nodeToIndex[nodeName]
	if !exists {
		return
	}

	delete(b.nodeToIndex, nodeName)

	if bucketNodes, ok := b.indexToNodes[index]; ok && bucketNodes[nodeName] {
		delete(bucketNodes, nodeName)

		b.buckets[index]--
	}
}

// sumBucketsLocked calculates the total number of cordon events across all buckets
// in the sliding window. This method must be called with the mutex locked.
// Returns the sum of all bucket values representing recent cordon events.
func (b *slidingWindowBreaker) sumBuckets() int {
	sum := 0

	for _, v := range b.buckets {
		sum += v
	}

	return sum
}

// Bound names the configured limit that produced the effective threshold. It appears in
// logs and as the bound label of fault_quarantine_breaker_threshold_nodes and of
// fault_quarantine_breaker_cordoned_threshold_nodes.
type Bound string

const (
	// boundNone is the zero value, reported when no bound is configured.
	boundNone       Bound = ""
	boundPercentage Bound = "percentage"
	boundMaxNodes   Bound = "maxNodes"
	// boundFleetSize is reported when a configured bound exceeded the fleet size and was
	// clamped to it.
	boundFleetSize Bound = "fleetSize"
	// boundMaxCordonedNodes names the standing bound on the count of quarantined nodes. When it
	// is the standing bound that binds, the standing threshold gauge reports it at each
	// evaluation that reads that count, and the threshold gauge reports it when that count,
	// rather than the rate inside Window, is what tripped the breaker.
	boundMaxCordonedNodes Bound = "maxCordonedNodes"
	// boundMaxCordonedPercentage is the percentage form of boundMaxCordonedNodes.
	boundMaxCordonedPercentage Bound = "maxCordonedPercentage"
	// boundNoGPUNodes is reported when no GPU nodes are counted, where a node cordoned in the
	// window that is still in the cluster trips the breaker.
	boundNoGPUNodes Bound = "noGPUNodes"
)

// resolveThreshold turns a percentage bound and an absolute bound into a single node count,
// along with the bound that produced it. Shared by the rate pair and the standing pair so both
// resolve identically: when both are configured the lower one binds, so growing the fleet
// cannot silently raise the effective limit. Returns boundNone when neither is configured.
//
// Scaling a percentage above 100 is clamped to the fleet size here because the int conversion
// is the unsafe part, not because the result is unreachable; callers decide separately whether
// an absolute bound above the fleet size should be clamped.
func resolveThreshold(
	totalNodes int, percentage float64, percentageBound Bound, maxNodes int, maxNodesBound Bound,
) (int, Bound) {
	threshold, bound := 0, boundNone

	// With no node counted, a percentage is not a bound: it would give a threshold of 0,
	// which each evaluation reaches. Only a breaker that applies its absolute bounds with
	// no node counted (ADR-073) resolves its thresholds for a node count of 0.
	if percentage > 0 && totalNodes > 0 {
		// Compared as a float before converting: a percentage large enough to exceed
		// math.MaxInt makes the int conversion implementation-defined per the Go spec, and
		// a negative result would slip past the comparisons above and trip immediately.
		scaled := math.Ceil(float64(totalNodes) * percentage / 100)
		if scaled > float64(totalNodes) {
			threshold, bound = totalNodes, boundFleetSize
		} else {
			threshold, bound = int(scaled), percentageBound
		}
	}

	if maxNodes > 0 && (threshold == 0 || maxNodes < threshold) {
		threshold = maxNodes
		bound = maxNodesBound
	}

	return threshold, bound
}

// tripThreshold returns the recent-cordon count that trips the breaker for the given GPU
// node count, along with the bound that produced it.
func (b *slidingWindowBreaker) tripThreshold(totalNodes int) (int, Bound) {
	threshold, bound := resolveThreshold(totalNodes, b.cfg.TripPercentage, boundPercentage,
		b.cfg.TripMaxNodes, boundMaxNodes)

	// A threshold above the fleet size can never be reached, which would turn either bound
	// into an off switch for the breaker. Clamp so a too-large value degrades to "every node"
	// instead of "never trip"; the bound label reports when this happens. Safe here because
	// the window counter only ever counts cordon events this breaker recorded for GPU nodes,
	// so it cannot exceed the GPU fleet size.
	if b.capsWindowBound(totalNodes) && threshold > totalNodes {
		threshold = totalNodes
		bound = boundFleetSize
	}

	return threshold, bound
}

// capsWindowBound reports whether the window threshold is capped at the node count.
//
// With no node counted, a cap of 0 would trip with no quarantine at all. The fallback
// breaker has no cap: it usually has very few nodes, and a cap at that number would trip
// it at the first quarantine (ADR-073).
func (b *slidingWindowBreaker) capsWindowBound(totalNodes int) bool {
	return totalNodes > 0 && b.cfg.role != roleUnplaced
}

// lowestThreshold applies the lowest threshold of ADR-073 to one threshold of the breaker.
// When node groups are set, a threshold that would be 1 is 2: a threshold of 1 trips at the
// first quarantine, and that trip halts the event stream for all nodes. The bound keeps its
// name. With no node groups the threshold does not change.
//
// It logs a warning when the rule starts to apply to the threshold, and not again while
// the rule still applies.
func (b *slidingWindowBreaker) lowestThreshold(
	ctx context.Context, kind thresholdKind, threshold int, bound Bound,
) int {
	if b.cfg.role == roleCluster {
		return threshold
	}

	applies := bound != boundNone && threshold == 1

	b.mu.Lock()
	started := applies && !b.lowestApplies[kind]
	b.lowestApplies[kind] = applies
	b.mu.Unlock()

	if !applies {
		return threshold
	}

	if started {
		slog.WarnContext(ctx, "Circuit breaker: a bound gives a threshold of 1; the lowest threshold applies",
			"breaker", b.group(), "kind", kind, "bound", bound, "lowestThreshold", lowestThresholdWithGroups)
	}

	return lowestThresholdWithGroups
}

// standingThreshold returns the standing quarantined-node count that trips the breaker for the
// given GPU node count, along with the bound that produced it. Resolved like tripThreshold but
// from the standing pair. A limit that the percentage gives is at least StandingFloor, unless a
// lower TripMaxCordonedNodes binds.
//
// Deliberately NOT clamped to the fleet size, unlike tripThreshold. The quarantined count comes
// from the annotation index over every watched node, while totalNodes counts only GPU-labelled
// ones (see NodeInformer.GetNodeCounts, which keeps watching all nodes so a quarantined node
// whose GPU label is temporarily absent stays recoverable). The count can therefore legitimately
// exceed totalNodes, and clamping would trip the breaker spuriously whenever it did.
func (b *slidingWindowBreaker) standingThreshold(totalNodes int) (int, Bound) {
	threshold, bound := resolveThreshold(totalNodes, b.cfg.TripMaxCordonedPercentage, boundMaxCordonedPercentage,
		b.cfg.TripMaxCordonedNodes, boundMaxCordonedNodes)

	// The floor raises only the limit that the percentage gives, also when the fleet size clamps it, so an explicit
	// maxCordonedNodes still binds.
	if (bound == boundMaxCordonedPercentage || bound == boundFleetSize) && threshold < b.cfg.StandingFloor {
		threshold, bound = b.cfg.StandingFloor, boundMaxCordonedPercentage

		if n := b.cfg.TripMaxCordonedNodes; n > 0 && n < threshold {
			threshold, bound = n, boundMaxCordonedNodes
		}
	}

	return threshold, bound
}

// standingBoundReached reports whether the number of nodes NVSentinel currently holds
// quarantined has reached the given standing threshold, and returns that count for logging.
// The threshold and bound come from standingThreshold. standingBoundReached also sets the
// two standing gauges to that count and that threshold. A breaker with no standing bound
// returns before that, so it reports neither gauge.
//
// The window bounds limit the rate of cordoning, not the total, so a rate that stays under
// the threshold still cordons without limit given enough windows. This bound is the only
// one that caps how many nodes are held at once. Opt-in: boundNone skips the lookup entirely,
// so a deployment configuring neither standing bound makes no extra API call.
func (b *slidingWindowBreaker) standingBoundReached(
	ctx context.Context, threshold int, bound Bound,
) (int, bool, error) {
	if bound == boundNone {
		return -1, false, nil
	}

	cordonedNodes, err := b.cfg.K8sClient.GetCordonedNodes(ctx)
	if err != nil {
		return -1, false, fmt.Errorf("failed to get cordoned node count: %w", err)
	}

	metrics.SetFaultQuarantineBreakerCordonedNodes(b.group(), float64(cordonedNodes))
	metrics.SetFaultQuarantineBreakerCordonedThresholdNodes(b.group(), float64(threshold), string(bound))

	return cordonedNodes, cordonedNodes >= threshold, nil
}

// IsTripped checks if the circuit breaker should prevent further node cordoning.
// It returns true if:
// 1. The breaker is already in TRIPPED state, OR
// 2. Recent cordon events reach the configured threshold
// The threshold is the lower of the configured percentage of GPU nodes and TripMaxNodes,
// clamped to the fleet size. The breaker trips when the recent-cordon count reaches it.
func (b *slidingWindowBreaker) IsTripped(ctx context.Context) (bool, error) {
	if b.CurrentState() == StateTripped {
		return true, nil
	}

	reached, _, err := b.evaluate(ctx)
	if err != nil {
		return false, err
	}

	if reached {
		err := b.ForceState(ctx, StateTripped)
		if err != nil {
			slog.ErrorContext(ctx, "Error forcing circuit breaker state to TRIPPED", "error", err)
			return true, fmt.Errorf("error forcing circuit breaker state to TRIPPED: %w", err)
		}

		return true, nil
	}

	metrics.SetFaultQuarantineBreakerState(b.group(), string(StateClosed))

	return false, nil
}

// evaluate reports whether the counts of the breaker have reached a bound, and which bound.
// It checks the window bounds before the standing bounds. It does not change the state:
// IsTripped does that for one breaker, and the grouped breaker does it for its breakers.
func (b *slidingWindowBreaker) evaluate(ctx context.Context) (bool, Bound, error) {
	totalNodes, err := b.getTotalNodes(ctx)
	if err != nil {
		slog.ErrorContext(ctx, "Failed to get total nodes", "breaker", b.group(), "error", err)

		return false, boundNone, fmt.Errorf("failed to get total nodes: %w", err)
	}

	metrics.SetFaultQuarantineBreakerNodes(b.group(), float64(totalNodes))

	if totalNodes == 0 {
		rule, err := b.noNodesRule(ctx)
		if err != nil {
			return false, boundNone, err
		}

		switch rule {
		case noNodesStaysClosed:
			b.reportNoNodes()

			return false, boundNone, nil
		case noNodesTripsOnCordon:
			return b.noManagedNodesReached(ctx)
		case noNodesAbsoluteBounds:
			// The bounds of the breaker apply. resolveThreshold gives no threshold for a
			// percentage, and the window threshold has no cap.
		}
	}

	return b.evaluateBounds(ctx, totalNodes)
}

// evaluateBounds reports whether the counts have reached a window bound or a standing
// bound of the breaker, for the given node count.
func (b *slidingWindowBreaker) evaluateBounds(ctx context.Context, totalNodes int) (bool, Bound, error) {
	now := time.Now()

	b.mu.Lock()

	b.slideWindow(now)
	recentCordonedNodes := b.sumBuckets()
	threshold, bindingBound := b.tripThreshold(totalNodes)

	b.mu.Unlock()

	threshold = b.lowestThreshold(ctx, windowThresholdKind, threshold, bindingBound)
	// A threshold of 0 means no window bound is configured. Comparing against it with >=
	// would trip on every evaluation with no cordons at all, so the rate check only
	// applies when a window bound actually exists.
	reached := bindingBound != boundNone && recentCordonedNodes >= threshold

	// Only consulted when the window bounds have not already tripped. The standing bound can
	// add a reason to trip but must never remove one: a lookup failure here would otherwise
	// return early and leave a breaker unlatched that the window bounds had already earned.
	cordonedNodes := -1

	if !reached {
		standingLimit, standingBound := b.standingThreshold(totalNodes)
		standingLimit = b.lowestThreshold(ctx, standingThresholdKind, standingLimit, standingBound)

		var (
			standingReached bool
			err             error
		)

		cordonedNodes, standingReached, err = b.standingBoundReached(ctx, standingLimit, standingBound)
		if err != nil {
			slog.ErrorContext(ctx, "Failed to get cordoned node count", "breaker", b.group(), "error", err)

			return false, boundNone, err
		}

		if standingReached {
			threshold, bindingBound = standingLimit, standingBound
			reached = true
		}
	}

	slog.DebugContext(ctx, "Recent cordoned nodes status",
		"breaker", b.group(),
		"recentCordonedNodes", recentCordonedNodes,
		"cordonedNodes", cordonedNodes,
		"totalNodes", totalNodes,
		"tripPercentage", b.cfg.TripPercentage,
		"tripMaxNodes", b.cfg.TripMaxNodes,
		"tripMaxCordonedNodes", b.cfg.TripMaxCordonedNodes,
		"tripMaxCordonedPercentage", b.cfg.TripMaxCordonedPercentage,
		"threshold", threshold,
		"bindingBound", bindingBound)

	b.reportUtilization(recentCordonedNodes, totalNodes)
	metrics.SetFaultQuarantineBreakerThresholdNodes(b.group(), float64(threshold), string(bindingBound))

	return reached, bindingBound, nil
}

// noNodesRule returns what the breaker does when it counts no node.
func (b *slidingWindowBreaker) noNodesRule(ctx context.Context) (noNodesRule, error) {
	switch b.cfg.role {
	case roleNodeGroup:
		// A node counts in a group only because it matches the group, so a group with no
		// nodes has no node count to compute a limit from.
		return noNodesStaysClosed, nil
	case roleUnplaced:
		// An entry in the window of the fallback breaker counts until it expires, also
		// after the node gets a placement or is deleted.
		return noNodesAbsoluteBounds, nil
	case roleClusterWithGroups:
		// The rule of a cluster with no managed nodes reads the count of the full cluster,
		// whichever breaker counts those nodes. When nodes of the cluster match the managed
		// node label and other breakers count each of them, the label is correct.
		clusterManagedNodes, err := b.cfg.clusterManagedNodes(ctx)
		if err != nil {
			return noNodesTripsOnCordon, fmt.Errorf("failed to get the managed node count of the cluster: %w", err)
		}

		if clusterManagedNodes > 0 {
			return noNodesAbsoluteBounds, nil
		}

		return noNodesTripsOnCordon, nil
	case roleCluster:
		return noNodesTripsOnCordon, nil
	}

	return noNodesTripsOnCordon, nil
}

// reportUtilization sets the utilization of the breaker. A breaker with a node count of 0
// reports 0. The fallback breaker has no percentage bound, and it reports no utilization.
func (b *slidingWindowBreaker) reportUtilization(recentCordonedNodes, totalNodes int) {
	if b.cfg.role == roleUnplaced {
		return
	}

	utilization := 0.0
	if totalNodes > 0 {
		utilization = float64(recentCordonedNodes) / float64(totalNodes)
	}

	metrics.SetFaultQuarantineBreakerUtilization(b.group(), utilization)
}

// reportNoNodes reports a node group that counts no node and has nothing to limit.
func (b *slidingWindowBreaker) reportNoNodes() {
	metrics.SetFaultQuarantineBreakerUtilization(b.group(), 0)
	metrics.SetFaultQuarantineBreakerThresholdNodes(b.group(), 0, string(boundNone))

	// The standing gauges must not keep the values of the last check that had nodes. A
	// group with no nodes holds no quarantined node, and no standing threshold applies to
	// it. The threshold has no series, and not the value 0, so that a comparison of the
	// two gauges gives no result for the group.
	if b.cfg.TripMaxCordonedNodes > 0 || b.cfg.TripMaxCordonedPercentage > 0 {
		metrics.SetFaultQuarantineBreakerCordonedNodes(b.group(), 0)
		metrics.DeleteFaultQuarantineBreakerCordonedThresholdNodes(b.group())
	}
}

// ForceState manually sets the circuit breaker state to CLOSED or TRIPPED.
// This bypasses the normal threshold checking and directly controls the breaker state.
// If a WriteStateFn is configured, it persists the state change. This method is thread-safe.
func (b *slidingWindowBreaker) ForceState(ctx context.Context, s State) error {
	b.mu.Lock()
	b.state = s
	b.mu.Unlock()

	metrics.SetFaultQuarantineBreakerState(b.group(), string(s))

	err := b.cfg.K8sClient.WriteCircuitBreakerState(
		ctx, b.cfg.ConfigMapName, b.cfg.ConfigMapNamespace, s)
	if err != nil {
		slog.ErrorContext(ctx, "Error writing circuit breaker state", "error", err)
		return fmt.Errorf("error writing circuit breaker state: %w", err)
	}

	slog.InfoContext(ctx, "ForceState changed", "state", s)

	return nil
}

// group returns the name of this breaker in the group label of its metrics.
func (b *slidingWindowBreaker) group() string {
	if b.cfg.Group == "" {
		return DefaultGroup
	}

	return b.cfg.Group
}

// CurrentState returns the current state of the circuit breaker (CLOSED or TRIPPED).
// This method is thread-safe and provides read-only access to the breaker state.
func (b *slidingWindowBreaker) CurrentState() State {
	b.mu.RLock()
	defer b.mu.RUnlock()

	return b.state
}

func (b *slidingWindowBreaker) GetCursorMode(ctx context.Context) (CursorMode, error) {
	return b.cfg.K8sClient.ReadCursorMode(ctx, b.cfg.ConfigMapName, b.cfg.ConfigMapNamespace)
}

func (b *slidingWindowBreaker) SetCursorMode(ctx context.Context, mode CursorMode) error {
	return b.cfg.K8sClient.WriteCursorMode(ctx, b.cfg.ConfigMapName, b.cfg.ConfigMapNamespace, mode)
}

// getTotalNodes reads the GPU node count from the synced NodeInformer cache.
func (b *slidingWindowBreaker) getTotalNodes(ctx context.Context) (int, error) {
	startTime := time.Now()
	result := nodeCountSuccess

	defer func() {
		metrics.FaultQuarantineGetTotalNodesDuration.WithLabelValues(string(result)).Observe(time.Since(startTime).Seconds())
	}()

	totalNodes, err := b.cfg.K8sClient.GetTotalNodes(ctx)
	if err != nil {
		result = nodeCountError

		metrics.FaultQuarantineGetTotalNodesErrors.WithLabelValues("api_error").Inc()

		return 0, fmt.Errorf("GetTotalNodes failed: %w", err)
	}

	return totalNodes, nil
}

// noManagedNodesReached is called when no managed nodes are counted. It reports a trip if a node
// cordoned in the window is still in the cluster, since that means the managed node label does
// not match the nodes being quarantined. A cordoned node that has since been deleted is not
// evidence of that: replacing the last managed node after quarantining it leaves a cordon in
// the window and no managed nodes. Otherwise the breaker stays CLOSED.
func (b *slidingWindowBreaker) noManagedNodesReached(ctx context.Context) (bool, Bound, error) {
	b.mu.Lock()
	b.slideWindow(time.Now())
	recentCordonedNodes := slices.Collect(maps.Keys(b.nodeToIndex))
	b.mu.Unlock()

	metrics.SetFaultQuarantineBreakerThresholdNodes(b.group(), 1, string(boundNoGPUNodes))

	presentNode := ""

	for _, name := range recentCordonedNodes {
		exists, err := b.cfg.K8sClient.NodeExists(ctx, name)
		if err != nil {
			slog.ErrorContext(ctx, "Failed to check whether a cordoned node exists", "node", name, "error", err)

			return false, boundNone, fmt.Errorf("failed to check whether node %s exists: %w", name, err)
		}

		if exists {
			presentNode = name

			break
		}
	}

	if presentNode == "" {
		metrics.SetFaultQuarantineBreakerUtilization(b.group(), 0)

		return false, boundNone, nil
	}

	slog.ErrorContext(ctx, "Circuit breaker: nodes were cordoned but no GPU nodes are counted; tripping",
		"recentCordonedNodes", len(recentCordonedNodes), "node", presentNode)

	return true, boundNoGPUNodes, nil
}
