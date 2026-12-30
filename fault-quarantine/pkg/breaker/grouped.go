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
	"strings"
	"sync"

	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/metrics"
)

// TripStore keeps the cause of a trip in the trippedBy key of the circuit breaker
// ConfigMap (ADR-073). The key names the breaker and the bound, for example "lpu/maxNodes".
type TripStore interface {
	// WriteCircuitBreakerTrip sets status to TRIPPED and trippedBy in one update of the
	// ConfigMap, so that a write that fails cannot leave a trip with no cause. An empty
	// trippedBy removes the key: an operator set the state, and no breaker reached a bound.
	WriteCircuitBreakerTrip(ctx context.Context, name, namespace, trippedBy string) error
	// ReadCircuitBreakerTrippedBy returns the trippedBy key, or an empty string when the
	// ConfigMap does not have the key.
	ReadCircuitBreakerTrippedBy(ctx context.Context, name, namespace string) (string, error)
	// ClearStaleCircuitBreakerTrippedBy removes the trippedBy key when status is not
	// TRIPPED. It reads status and removes the key in one update of the ConfigMap, so it
	// cannot remove the cause of a trip that a different pod records at the same time.
	ClearStaleCircuitBreakerTrippedBy(ctx context.Context, name, namespace string) error
}

// ErrTripNotRecorded is the error that IsTripped wraps when the breaker is tripped and the
// write of the trip to the ConfigMap failed. The next call of IsTripped writes the trip
// again.
var ErrTripNotRecorded = errors.New("circuit breaker trip is not recorded")

// GroupLookup returns the name of the breaker that counts a node: its node group,
// UnplacedGroup for a node that has no placement because a rule failed for it, or
// DefaultGroup for a node in no group.
type GroupLookup func(nodeName string) string

// GroupCounts returns the node count that a breaker measures against, and the number
// of those nodes that NVSentinel holds quarantined.
type GroupCounts func(group string) (total, cordoned int, err error)

// GroupSpec is the name and the limits of one breaker. A caller gives one for each node
// group. NewGroupedBreaker fills the Group, the K8sClient,
// and the ConfigMap fields of Config.
type GroupSpec struct {
	Name   string
	Config Config
}

// GroupedCircuitBreaker is a CircuitBreaker that has one breaker for each node group.
type GroupedCircuitBreaker interface {
	CircuitBreaker

	// ForgetDeletedNodesOfGroup removes the quarantines of deleted nodes from the window of
	// a node group. Call it when the last node of the group is deleted. It does nothing for
	// a name that is not a node group.
	ForgetDeletedNodesOfGroup(ctx context.Context, group string) error
}

// groupClient gives one breaker the node counts of its own group. The other operations go
// to the shared client.
type groupClient struct {
	K8sClientOperations

	group  string
	counts GroupCounts
}

// groupCountsKey is the context key of the counts that one check of a breaker uses.
type groupCountsKey struct{}

// groupCountsRead is one read of the counts of a breaker.
type groupCountsRead struct {
	total, cordoned int
	err             error
}

// withOneRead reads the counts of the breaker one time and returns a context that has
// them. A check that uses this context computes the threshold and compares the quarantined
// nodes with the same read, also when the nodes change during the check.
func (c *groupClient) withOneRead(ctx context.Context) context.Context {
	return context.WithValue(ctx, groupCountsKey{}, c.read())
}

func (c *groupClient) read() groupCountsRead {
	total, cordoned, err := c.counts(c.group)

	return groupCountsRead{total: total, cordoned: cordoned, err: err}
}

// readFor returns the counts that the context has. A context with no counts gets a new read.
func (c *groupClient) readFor(ctx context.Context) groupCountsRead {
	if read, ok := ctx.Value(groupCountsKey{}).(groupCountsRead); ok {
		return read
	}

	return c.read()
}

func (c *groupClient) GetTotalNodes(ctx context.Context) (int, error) {
	read := c.readFor(ctx)

	return read.total, read.err
}

func (c *groupClient) GetCordonedNodes(ctx context.Context) (int, error) {
	read := c.readFor(ctx)

	return read.cordoned, read.err
}

// groupedBreaker (the grouped breaker) has one breaker for each node group, the fallback
// breaker, and the cluster breaker (ADR-073). It implements CircuitBreaker for a
// configuration with node groups.
//
// Node groups change when a breaker trips. They do not change what a trip halts: there is
// one state, and a trip of any breaker halts the event stream for all nodes.
type groupedBreaker struct {
	// order is the order of evaluation: the node groups in the order of membership, then
	// the fallback breaker, then the cluster breaker.
	order    []string
	breakers map[string]*slidingWindowBreaker
	// nodeGroups has the names of the breakers that are node groups.
	nodeGroups map[string]struct{}

	// clients has the client of each breaker. IsTripped reads the counts of a breaker one
	// time for each check with it.
	clients map[string]*groupClient

	lookup GroupLookup
	client K8sClientOperations
	store  TripStore

	configMapName      string
	configMapNamespace string

	// mu guards state and pendingTrip. trip, recordTrip and ForceState hold it during the
	// change of the state series and the write of the ConfigMap, so that the order of
	// those changes is the order of the state changes. CurrentState and IsTripped wait for
	// that write. The windows of the breakers have their own locks.
	mu    sync.Mutex
	state State
	// pendingTrip is the trippedBy value of a trip of this process that is not in the
	// ConfigMap, for example "lpu/maxNodes". Each check writes it again. It is empty when
	// there is nothing to write.
	pendingTrip string
}

// NewGroupedBreaker builds one breaker for each group, the fallback breaker from unplaced,
// and the cluster breaker from cluster. groups must be in the order of membership: the
// order in which a node is matched to a group, where the first group that matches wins.
// cluster.K8sClient gives the shared ConfigMap and the managed node count of the full cluster.
// lookup and counts give the breaker of a node and the counts of each breaker.
func NewGroupedBreaker(
	ctx context.Context,
	cluster Config,
	groups []GroupSpec,
	unplaced Config,
	lookup GroupLookup,
	counts GroupCounts,
	store TripStore,
) (GroupedCircuitBreaker, error) {
	if cluster.K8sClient == nil || lookup == nil || counts == nil || store == nil {
		return nil, errors.New("the grouped breaker requires a client, a lookup, counts, and a trip store")
	}

	specs, err := breakerSpecs(cluster, groups, unplaced)
	if err != nil {
		return nil, err
	}

	g := &groupedBreaker{
		breakers:           make(map[string]*slidingWindowBreaker, len(specs)),
		nodeGroups:         make(map[string]struct{}, len(groups)),
		clients:            make(map[string]*groupClient, len(specs)),
		lookup:             lookup,
		client:             cluster.K8sClient,
		store:              store,
		configMapName:      cluster.ConfigMapName,
		configMapNamespace: cluster.ConfigMapNamespace,
		state:              StateClosed,
	}

	for _, spec := range specs {
		cfg := spec.Config
		cfg.Group = spec.Name
		cfg.ConfigMapName = cluster.ConfigMapName
		cfg.ConfigMapNamespace = cluster.ConfigMapNamespace
		client := &groupClient{K8sClientOperations: cluster.K8sClient, group: spec.Name, counts: counts}
		cfg.K8sClient = client

		b, err := newWindowBreaker(cfg)
		if err != nil {
			return nil, fmt.Errorf("circuit breaker %q: %w", spec.Name, err)
		}

		g.order = append(g.order, spec.Name)
		g.breakers[spec.Name] = b
		g.clients[spec.Name] = client

		if cfg.role == roleNodeGroup {
			g.nodeGroups[spec.Name] = struct{}{}
		}
	}

	if err := g.restoreState(ctx); err != nil {
		return nil, err
	}

	return g, nil
}

// breakerSpecs returns the breakers in the order of evaluation: each node group, the
// fallback breaker, and the cluster breaker. It sets the role of each. It rejects a group
// with no name, with a reserved name, or with a name that another group has.
func breakerSpecs(cluster Config, groups []GroupSpec, unplaced Config) ([]GroupSpec, error) {
	specs := make([]GroupSpec, 0, len(groups)+2)
	seen := make(map[string]struct{}, len(groups))

	for _, group := range groups {
		if group.Name == "" || group.Name == DefaultGroup || group.Name == UnplacedGroup {
			return nil, fmt.Errorf("node group name %q is not valid: it must not be empty, %q, or %q",
				group.Name, DefaultGroup, UnplacedGroup)
		}

		if _, exists := seen[group.Name]; exists {
			return nil, fmt.Errorf("node group %q is configured more than one time", group.Name)
		}

		seen[group.Name] = struct{}{}

		group.Config.role = roleNodeGroup
		specs = append(specs, group)
	}

	unplaced.role = roleUnplaced
	specs = append(specs, GroupSpec{Name: UnplacedGroup, Config: unplaced})

	// The cluster client counts the nodes of the full cluster that match the managed node
	// label. The cluster breaker itself counts only the nodes that are in no group.
	cluster.role = roleClusterWithGroups
	cluster.clusterManagedNodes = cluster.K8sClient.GetTotalNodes
	specs = append(specs, GroupSpec{Name: DefaultGroup, Config: cluster})

	return specs, nil
}

// restoreState reads the state of the ConfigMap. After a restart while tripped, the breaker
// that trippedBy names reports TRIPPED.
//
// A status that cannot be read is an error. To continue as CLOSED would let fault-quarantine
// continue after a trip that is possibly still in the ConfigMap.
func (g *groupedBreaker) restoreState(ctx context.Context) error {
	err := g.client.EnsureCircuitBreakerConfigMap(ctx, g.configMapName, g.configMapNamespace, StateClosed)
	if err != nil {
		slog.ErrorContext(ctx, "Error ensuring circuit breaker config map", "error", err)
		return fmt.Errorf("error ensuring circuit breaker config map: %w", err)
	}

	// trippedBy explains a trip. With no trip it is stale, for example after a reset. The
	// removal reads status in the same update, so it keeps the cause of a trip that a
	// different pod records at the same time, for example during a rolling update. The
	// removal comes before the read of status: a trip that is in the ConfigMap after the
	// removal is then a trip that this breaker restores.
	if err := g.store.ClearStaleCircuitBreakerTrippedBy(ctx, g.configMapName, g.configMapNamespace); err != nil {
		return fmt.Errorf("error removing trippedBy: %w", err)
	}

	state, err := g.client.ReadCircuitBreakerState(ctx, g.configMapName, g.configMapNamespace)
	if err != nil {
		return fmt.Errorf("error reading circuit breaker state: %w", err)
	}

	if state != StateTripped {
		g.reportState("")

		return nil
	}

	trippedBy, err := g.store.ReadCircuitBreakerTrippedBy(ctx, g.configMapName, g.configMapNamespace)
	if err != nil {
		return fmt.Errorf("error reading trippedBy: %w", err)
	}

	g.mu.Lock()
	g.state = StateTripped
	g.mu.Unlock()

	reporting := g.reportingBreaker(trippedBy)

	slog.WarnContext(ctx, "Circuit breaker is TRIPPED at startup", "trippedBy", trippedBy, "breaker", reporting)

	g.reportState(reporting)

	return nil
}

// reportingBreaker returns the breaker that reports a trip with the given trippedBy key.
// With no key, or with a key that names a breaker that is not in the configuration, an
// operator or a different version set the trip. The cluster breaker then reports it, so
// that an alert on its state still matches.
func (g *groupedBreaker) reportingBreaker(trippedBy string) string {
	// The name of a bound has no "/", so the last one divides the breaker from the bound.
	name := trippedBy
	if i := strings.LastIndexByte(trippedBy, '/'); i >= 0 {
		name = trippedBy[:i]
	}

	if _, ok := g.breakers[name]; ok {
		return name
	}

	return DefaultGroup
}

// reportState sets the state series of each breaker. Only the breaker that tripped reports
// TRIPPED. The other breakers report CLOSED, although the event stream is halted for all
// nodes. An empty name reports each breaker as CLOSED.
func (g *groupedBreaker) reportState(tripped string) {
	for _, name := range g.order {
		state := StateClosed
		if name == tripped {
			state = StateTripped
		}

		metrics.SetFaultQuarantineBreakerState(name, string(state))
	}
}

// AddCordonEvent records the quarantine of a node in the window of its breaker.
func (g *groupedBreaker) AddCordonEvent(nodeName string) {
	name := g.lookup(nodeName)

	b, ok := g.breakers[name]
	if !ok {
		// Each quarantine must count in one breaker. The fallback breaker counts it, as it
		// counts a node with a placement error (ADR-073, fail closed).
		slog.Error("Circuit breaker: the breaker of a node is not in the configuration; "+
			"the fallback breaker counts the quarantine",
			"node", nodeName, "breaker", name, "fallbackBreaker", UnplacedGroup)

		b = g.breakers[UnplacedGroup]
	}

	b.AddCordonEvent(nodeName)
}

// ForgetDeletedNodes removes the quarantines of deleted nodes from the window of the cluster
// breaker. The caller calls it when the last node of the full cluster that matches the
// managed node label is deleted, which is the rule of the cluster breaker.
func (g *groupedBreaker) ForgetDeletedNodes(ctx context.Context) error {
	return g.breakers[DefaultGroup].ForgetDeletedNodes(ctx)
}

// ForgetDeletedNodesOfGroup removes the quarantines of deleted nodes from the window of a
// node group. The fallback breaker forgets nothing: its entries count until they expire.
func (g *groupedBreaker) ForgetDeletedNodesOfGroup(ctx context.Context, group string) error {
	if _, ok := g.nodeGroups[group]; !ok {
		return nil
	}

	if err := g.breakers[group].ForgetDeletedNodes(ctx); err != nil {
		return fmt.Errorf("circuit breaker %q: %w", group, err)
	}

	return nil
}

// IsTripped checks each node group in the order of membership, then the fallback breaker,
// then the cluster breaker. The first breaker that has reached a bound trips. It fails when
// a breaker cannot read its counts.
func (g *groupedBreaker) IsTripped(ctx context.Context) (bool, error) {
	if g.CurrentState() == StateTripped {
		return true, g.recordTrip(ctx)
	}

	for _, name := range g.order {
		reached, bound, err := g.breakers[name].evaluate(g.clients[name].withOneRead(ctx))
		if err != nil {
			return false, fmt.Errorf("circuit breaker %q: %w", name, err)
		}

		if reached {
			return true, g.trip(ctx, name, bound)
		}
	}

	return false, nil
}

// trip sets the state to TRIPPED and keeps which breaker and which bound tripped. In one
// process the first trip wins: a check that runs at the same time and finds a second
// breaker at its bound changes nothing.
func (g *groupedBreaker) trip(ctx context.Context, name string, bound Bound) error {
	g.mu.Lock()

	if g.state == StateTripped {
		g.mu.Unlock()

		return g.recordTrip(ctx)
	}

	trippedBy := fmt.Sprintf("%s/%s", name, bound)

	g.state = StateTripped
	g.pendingTrip = trippedBy
	g.reportState(name)

	g.mu.Unlock()

	slog.ErrorContext(ctx, "Circuit breaker TRIPPED", "breaker", name, "bound", bound, "trippedBy", trippedBy)

	return g.recordTrip(ctx)
}

// recordTrip writes status and trippedBy to the ConfigMap in one update, one time for each
// trip. After a write that failed, the breaker stays tripped in this process, and IsTripped
// returns an error that wraps ErrTripNotRecorded. The caller must call IsTripped again: each
// call writes again until a write succeeds.
func (g *groupedBreaker) recordTrip(ctx context.Context) error {
	g.mu.Lock()
	defer g.mu.Unlock()

	if g.pendingTrip == "" {
		return nil
	}

	err := g.store.WriteCircuitBreakerTrip(ctx, g.configMapName, g.configMapNamespace, g.pendingTrip)
	if err != nil {
		slog.ErrorContext(ctx, "Error writing circuit breaker trip", "trippedBy", g.pendingTrip, "error", err)

		return fmt.Errorf("%w: error writing circuit breaker trip %q: %w", ErrTripNotRecorded, g.pendingTrip, err)
	}

	g.pendingTrip = ""

	return nil
}

// ForceState sets the one state of the breakers. No breaker reached a bound, so there is no
// trippedBy: the cluster breaker reports a TRIPPED state that is set here. A trip that is
// not in the ConfigMap is dropped. As for the breaker with no node groups, a write that
// fails is not tried again.
func (g *groupedBreaker) ForceState(ctx context.Context, s State) error {
	g.mu.Lock()
	defer g.mu.Unlock()

	g.state = s
	g.pendingTrip = ""

	tripped := ""
	if s == StateTripped {
		tripped = DefaultGroup
	}

	g.reportState(tripped)

	if err := g.writeForcedState(ctx, s); err != nil {
		slog.ErrorContext(ctx, "Error writing circuit breaker state", "error", err)
		return fmt.Errorf("error writing circuit breaker state: %w", err)
	}

	slog.InfoContext(ctx, "ForceState changed", "state", s)

	return nil
}

// writeForcedState writes a state that no breaker reached. TRIPPED is one update that sets
// status and removes trippedBy. For each other state, status is written first: the removal
// of trippedBy then reads that status in its own update.
func (g *groupedBreaker) writeForcedState(ctx context.Context, s State) error {
	if s == StateTripped {
		return g.store.WriteCircuitBreakerTrip(ctx, g.configMapName, g.configMapNamespace, "")
	}

	if err := g.client.WriteCircuitBreakerState(ctx, g.configMapName, g.configMapNamespace, s); err != nil {
		return err
	}

	return g.store.ClearStaleCircuitBreakerTrippedBy(ctx, g.configMapName, g.configMapNamespace)
}

// CurrentState returns the one state of the breakers.
func (g *groupedBreaker) CurrentState() State {
	g.mu.Lock()
	defer g.mu.Unlock()

	return g.state
}

// GetCursorMode reads the one cursor of the shared ConfigMap. There is one cursor because
// there is one event stream.
func (g *groupedBreaker) GetCursorMode(ctx context.Context) (CursorMode, error) {
	return g.client.ReadCursorMode(ctx, g.configMapName, g.configMapNamespace)
}

func (g *groupedBreaker) SetCursorMode(ctx context.Context, mode CursorMode) error {
	return g.client.WriteCursorMode(ctx, g.configMapName, g.configMapNamespace, mode)
}
