// Copyright (c) 2026, NVIDIA CORPORATION. All rights reserved.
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

package evaluator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/nvidia/nvsentinel/commons/pkg/statemanager"
	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/data-models/pkg/model/modeltest"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/common"
	annotation "github.com/nvidia/nvsentinel/fault-quarantine/pkg/healthEventsAnnotation"
	"github.com/nvidia/nvsentinel/node-drainer/pkg/config"
	"github.com/nvidia/nvsentinel/node-drainer/pkg/customdrain"
	"github.com/nvidia/nvsentinel/node-drainer/pkg/informers"
	"github.com/nvidia/nvsentinel/node-drainer/pkg/metrics"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
)

type nodeSelectorInformers struct {
	InformersInterface
	nodes   map[string]*v1.Node
	deleted map[string]bool
	// liveNodes is the API server view. A nil map serves nodes, so the cache and the API server agree.
	liveNodes map[string]*v1.Node
	liveErr   error
	liveReads int
	// liveHangs makes the live read wait for the caller's deadline, as a server that does not answer.
	liveHangs    bool
	liveDeadline time.Time
	podChecks    int
	// namespaceLists counts the lists of the namespaces of the pods of a node.
	namespaceLists int
}

// GetNode serves the node cache the drain path decision reads. A miss is a NotFound, as in
// the real informer.
func (i *nodeSelectorInformers) GetNode(nodeName string) (*v1.Node, error) {
	node, exists := i.nodes[nodeName]
	if !exists {
		return nil, fmt.Errorf("node %s not found in cache: %w", nodeName,
			apierrors.NewNotFound(v1.Resource("nodes"), nodeName))
	}

	return node, nil
}

// NodeDeleted stands in for the API server read: a node missing from the cache is deleted only
// when the test says so, and otherwise is one the cache has not caught up with.
func (i *nodeSelectorInformers) NodeDeleted(_ context.Context, nodeName string) (bool, error) {
	return i.deleted[nodeName], nil
}

// GetLiveNode serves the API server view, which can differ from the cache.
func (i *nodeSelectorInformers) GetLiveNode(ctx context.Context, nodeName string) (*v1.Node, error) {
	i.liveReads++
	i.liveDeadline, _ = ctx.Deadline()

	if i.liveHangs {
		<-ctx.Done()

		return nil, ctx.Err()
	}

	if i.liveErr != nil {
		return nil, i.liveErr
	}

	nodes := i.liveNodes
	if nodes == nil {
		nodes = i.nodes
	}

	node, exists := nodes[nodeName]
	if !exists {
		return nil, errors.New("node not found")
	}

	return node, nil
}

// GetNamespacesMatchingPattern stands in for the namespace scan custom drain does before
// creating its CR.
func (i *nodeSelectorInformers) GetNamespacesMatchingPattern(context.Context, string, string,
	string) ([]string, error) {
	i.namespaceLists++

	return []string{"workloads"}, nil
}

// CheckIfAllPodsAreEvictedInImmediateMode reports the native path's node as already empty.
// The real check can force-delete pods, so each call is counted.
func (i *nodeSelectorInformers) CheckIfAllPodsAreEvictedInImmediateMode(context.Context, []string, string,
	time.Duration, *protos.Entity, ...informers.PodFilter) bool {
	i.podChecks++
	return true
}

// FindEvictablePodsInNamespaceAndNode reports the native path's node as already empty.
func (i *nodeSelectorInformers) FindEvictablePodsInNamespaceAndNode(context.Context, string, string, *protos.Entity,
	...informers.PodFilter) ([]*v1.Pod, error) {
	i.podChecks++
	return nil, nil
}

type countingCustomDrainClient struct {
	existsCalls     int
	drainInProgress bool
	// completedCRs holds the names of the complete drain CRs of the node.
	completedCRs    []string
	eventCRExists   bool
	eventCRComplete bool
}

// DrainsForNode reports no CR by default, which makes custom drain ask for one to be created.
func (c *countingCustomDrainClient) DrainsForNode(context.Context, string) (bool, []string, error) {
	c.existsCalls++
	return c.drainInProgress, c.completedCRs, nil
}

// GetCRStatus reports the CR of the evaluated event.
func (c *countingCustomDrainClient) GetCRStatus(context.Context, string) (bool, bool, error) {
	return c.eventCRExists, c.eventCRComplete, nil
}

// otherEventID is the ID of an event other than the one that quarantinedEvent returns.
const otherEventID = "event-0"

// nodeQuarantinedFor returns a node whose quarantine annotation holds one event for each ID.
func nodeQuarantinedFor(t *testing.T, name string, eventIDs ...string) *v1.Node {
	t.Helper()

	events := annotation.NewHealthEventsAnnotationMap()

	for _, id := range eventIDs {
		event := &protos.HealthEvent{Id: id, NodeName: name, Agent: "test", CheckName: id}
		events.Events[annotation.CreateEventKeyForEntity(event, nil)] = event
	}

	raw, err := events.MarshalJSON()
	require.NoError(t, err)

	node := labelledNode(name, nil)
	node.Annotations = map[string]string{common.QuarantineHealthEventAnnotationKey: string(raw)}

	return node
}

// decisionRecorder stands in for the reconciler write of a new drain decision.
type decisionRecorder struct {
	decisions []*protos.DrainDecision
	err       error
}

// record keeps each decision and returns the configured error.
func (r *decisionRecorder) record(_ context.Context, decision *protos.DrainDecision) error {
	r.decisions = append(r.decisions, decision)

	return r.err
}

// newNodeSelectorEvaluator builds an evaluator whose custom drain is scoped by nodeSelector.
func newNodeSelectorEvaluator(t *testing.T, nodeSelector string,
	nodes map[string]*v1.Node) (*NodeDrainEvaluator, *countingCustomDrainClient) {
	t.Helper()

	cfg := config.TomlConfig{
		SystemNamespaces: "kube-*",
		UserNamespaces:   []config.UserNamespace{{Name: "*", Mode: config.ModeImmediateEvict}},
		CustomDrain:      customDrainTestConfig(nodeSelector),
	}

	client := &countingCustomDrainClient{}

	evaluator, err := NewNodeDrainEvaluator(cfg, &nodeSelectorInformers{nodes: nodes}, client)
	require.NoError(t, err)

	return evaluator.(*NodeDrainEvaluator), client
}

func customDrainTestConfig(nodeSelector string) config.CustomDrainConfig {
	return config.CustomDrainConfig{
		Enabled:               true,
		NodeSelector:          nodeSelector,
		TemplateMountPath:     "/etc/drain-template",
		TemplateFileName:      "drain-template.yaml",
		Namespace:             "nvsentinel",
		ApiGroup:              "nvsentinel.nvidia.com",
		Version:               "v1alpha1",
		Kind:                  "DrainRequest",
		StatusConditionType:   "DrainComplete",
		StatusConditionStatus: "True",
	}
}

// quarantinedEvent builds the minimal event that reaches the drain path decision.
func quarantinedEvent(nodeName string) model.HealthEventWithStatus {
	return model.HealthEventWithStatus{
		HealthEvent: &protos.HealthEvent{Id: "event-1", NodeName: nodeName},
		HealthEventStatus: &protos.HealthEventStatus{
			NodeQuarantined:        string(model.Quarantined),
			UserPodsEvictionStatus: &protos.OperationStatus{Status: string(model.StatusInProgress)},
		},
	}
}

func labelledNode(name string, labels map[string]string) *v1.Node {
	return &v1.Node{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels}}
}

// TestEvaluateEventWithDatabase_NodeSelector_RoutesEachNodeToItsDrainPath
// checks that a scoped custom drain leaves the unmatched nodes on native eviction.
func TestEvaluateEventWithDatabase_NodeSelector_RoutesEachNodeToItsDrainPath(t *testing.T) {
	nodes := map[string]*v1.Node{
		"slurm-node": quarantinedNode("slurm-node", map[string]string{"scheduler": "slurm"}),
		"kueue-node": quarantinedNode("kueue-node", map[string]string{"scheduler": "kueue"}),
		"plain-node": quarantinedNode("plain-node", nil),
	}

	tests := []struct {
		name        string
		nodeName    string
		customDrain bool
	}{
		{"matching node uses custom drain", "slurm-node", true},
		{"other scheduler keeps native eviction", "kueue-node", false},
		{"unlabelled node keeps native eviction", "plain-node", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			evaluator, client := newNodeSelectorEvaluator(t, "scheduler=slurm", nodes)
			recorder := &decisionRecorder{}

			result, err := evaluator.EvaluateEventWithDatabase(t.Context(), quarantinedEvent(tt.nodeName), nil, &sessionStore{},
				recorder.record)
			require.NoError(t, err)
			require.Len(t, recorder.decisions, 1)
			require.Same(t, recorder.decisions[0], result.DrainDecision)

			if tt.customDrain {
				require.Equal(t, ActionCreateCR, result.Action)
				require.Equal(t, 1, client.existsCalls, "one pass checks the custom drain CR once")
				require.Equal(t, model.DrainMethodCustom, result.DrainDecision.GetMethod())
				require.Equal(t, model.CustomDrainNodeSelectorRuleSet, result.DrainDecision.GetRuleSet())
			} else {
				require.Equal(t, ActionUpdateStatus, result.Action)
				require.Zero(t, client.existsCalls)
				require.Equal(t, model.DrainMethodBuiltIn, result.DrainDecision.GetMethod())
				require.Empty(t, result.DrainDecision.GetRuleSet())
			}
		})
	}
}

// TestEvaluateEventWithDatabase_NodeMissingFromCache_RetriesInsteadOfGuessing
// keeps an unresolvable node from silently falling back to the wrong drain path.
func TestEvaluateEventWithDatabase_NodeMissingFromCache_RetriesInsteadOfGuessing(t *testing.T) {
	evaluator, client := newNodeSelectorEvaluator(t, "scheduler=slurm", nil)
	recorder := &decisionRecorder{}

	result, err := evaluator.EvaluateEventWithDatabase(t.Context(), quarantinedEvent("absent-node"), nil, &sessionStore{},
		recorder.record)
	require.NoError(t, err)
	require.Equal(t, ActionWait, result.Action)
	require.Equal(t, time.Minute, result.WaitDelay)
	require.Nil(t, result.DrainDecision)
	require.Empty(t, recorder.decisions)
	require.Zero(t, client.existsCalls)
}

// slowAPIInformers misses the node in the cache, and its API server read never answers.
type slowAPIInformers struct {
	nodeSelectorInformers
	sawDeadline bool
}

// NodeDeleted waits for the caller's deadline, as a request to a server that does not answer does.
func (i *slowAPIInformers) NodeDeleted(ctx context.Context, _ string) (bool, error) {
	_, i.sawDeadline = ctx.Deadline()
	<-ctx.Done()

	return false, ctx.Err()
}

// TestEvaluateEventWithDatabase_NodeMissingFromCache_CancelsOnlyADeletedNode covers the check that
// runs first in EvaluateEventWithDatabase, before any drain path: a node missing from the cache is
// cancelled only when the API server confirms that it was deleted. A node the cache has not caught
// up with, or an API server read that does not answer, keeps the usual path: here, the wait of an
// AlreadyQuarantined event for the node.
func TestEvaluateEventWithDatabase_NodeMissingFromCache_CancelsOnlyADeletedNode(t *testing.T) {
	previous := nodeDeletedLookupTimeout
	nodeDeletedLookupTimeout = 50 * time.Millisecond
	t.Cleanup(func() { nodeDeletedLookupTimeout = previous })

	for _, tt := range []struct {
		name      string
		deleted   bool
		timesOut  bool
		cancelled bool
	}{
		{name: "deleted", deleted: true, cancelled: true},
		{name: "missing only from the cache"},
		{name: "lookup times out", timesOut: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			lookup := &slowAPIInformers{nodeSelectorInformers: nodeSelectorInformers{
				deleted: map[string]bool{"gone-node": tt.deleted},
			}}

			var podInformers InformersInterface = &lookup.nodeSelectorInformers
			if tt.timesOut {
				podInformers = lookup
			}

			cfg := config.TomlConfig{
				SystemNamespaces: "kube-*",
				UserNamespaces:   []config.UserNamespace{{Name: "*", Mode: config.ModeImmediateEvict}},
			}
			built, err := NewNodeDrainEvaluator(cfg, podInformers, nil)
			require.NoError(t, err)

			event := quarantinedEvent("gone-node")
			event.HealthEventStatus.NodeQuarantined = string(model.AlreadyQuarantined)
			recorder := &decisionRecorder{}

			start := time.Now()
			result, err := built.EvaluateEventWithDatabase(t.Context(), event, nil, &sessionStore{}, recorder.record)
			require.NoError(t, err)
			require.Less(t, time.Since(start), 5*time.Second)
			require.Empty(t, recorder.decisions)
			require.Zero(t, lookup.podChecks)
			require.Equal(t, tt.cancelled, result.NodeDeleted)

			if tt.timesOut {
				require.True(t, lookup.sawDeadline, "the API server read has its own deadline")
			}

			if tt.cancelled {
				require.Equal(t, ActionCancel, result.Action)
				require.Equal(t, model.Cancelled, result.Status)
				require.Nil(t, result.DrainDecision)
			} else {
				require.Equal(t, ActionWait, result.Action)
				require.Equal(t, time.Minute, result.WaitDelay)
			}
		})
	}
}

// TestEvaluateEventWithDatabase_CancelsWithoutQuarantineAnnotation covers a Quarantined or
// AlreadyQuarantined event whose node was replaced by a new node of the same name. The new node has
// no quarantine annotation. The cache can also miss the annotation of a new quarantine, so only the
// API server decides, and it is read only when the cache shows no annotation.
func TestEvaluateEventWithDatabase_CancelsWithoutQuarantineAnnotation(t *testing.T) {
	const nodeName = "gpu-node"

	replaced := labelledNode(nodeName, map[string]string{"pool": "quarantine-only"})
	quarantined := quarantinedNode(nodeName, nil)
	// The fault of the event recovered, and the fault of another event keeps the node quarantined.
	otherFaultOpen := labelledNode(nodeName, nil)
	otherFaultOpen.Annotations = map[string]string{
		common.QuarantineHealthEventAnnotationKey: `[{"id":"other-event","nodeName":"gpu-node","checkName":"other"}]`,
	}

	for _, tt := range []struct {
		name               string
		alreadyQuarantined bool
		cached             *v1.Node
		live               *v1.Node
		liveErr            error
		stopRules          bool
		decision           *protos.DrainDecision
		want               DrainAction
		wantLiveReads      int
	}{
		{name: "replaced node", cached: replaced, want: ActionCancel, wantLiveReads: 1},
		{name: "replaced node with a recorded drain", cached: replaced,
			decision: &protos.DrainDecision{Method: model.DrainMethodBuiltIn}, want: ActionCancel, wantLiveReads: 1},
		{name: "replaced node that matches a stop rule set", cached: replaced, stopRules: true,
			want: ActionCancel, wantLiveReads: 1},
		{name: "cache behind a new quarantine", cached: replaced, live: quarantined,
			want: ActionUpdateStatus, wantLiveReads: 1},
		{name: "API server read fails", cached: replaced, liveErr: errors.New("server unavailable"),
			want: ActionWait, wantLiveReads: 1},
		{name: "another fault keeps the node quarantined", cached: otherFaultOpen, live: replaced,
			want: ActionUpdateStatus},
		{name: "AlreadyQuarantined event of a replaced node", alreadyQuarantined: true, cached: replaced,
			want: ActionCancel, wantLiveReads: 1},
		{name: "AlreadyQuarantined event with the cache behind a quarantine", alreadyQuarantined: true,
			cached: replaced, live: quarantined, want: ActionWait, wantLiveReads: 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			nodes := &nodeSelectorInformers{nodes: map[string]*v1.Node{nodeName: tt.cached}, liveErr: tt.liveErr}
			if tt.live != nil {
				nodes.liveNodes = map[string]*v1.Node{nodeName: tt.live}
			}

			evaluator := newPassNodeEvaluator(t, "replaced-node", tt.stopRules, nodes)
			recorder := &decisionRecorder{}

			event := eventWithDecision(nodeName, tt.decision)
			if tt.alreadyQuarantined {
				event.HealthEventStatus.NodeQuarantined = string(model.AlreadyQuarantined)
			}

			result, err := evaluator.EvaluateEventWithDatabase(t.Context(), event, nil, &sessionStore{}, recorder.record)
			require.NoError(t, err)
			require.Equal(t, tt.want, result.Action)
			require.Equal(t, tt.wantLiveReads, nodes.liveReads)

			switch tt.want {
			case ActionCancel:
				require.Equal(t, model.Cancelled, result.Status)
				require.True(t, result.NodeDeleted, "the cancellation deletes the DrainRequest of the event")
				require.Empty(t, recorder.decisions, "a stop rule set records nothing for a replaced node")
				require.Zero(t, nodes.podChecks)
			case ActionWait:
				require.Equal(t, time.Minute, result.WaitDelay)
				require.Zero(t, nodes.podChecks)
			default:
				require.Positive(t, nodes.podChecks, "the drain goes on")
			}
		})
	}
}

// TestEvaluateEventWithDatabase_NoNodeSelector_SendsEveryNodeToCustomDrain
// A node missing from the cache but quarantined on the API server still goes to custom drain.
func TestEvaluateEventWithDatabase_NoNodeSelector_SendsEveryNodeToCustomDrain(t *testing.T) {
	evaluator, client := newNodeSelectorEvaluator(t, "", nil)
	evaluator.informers.(*nodeSelectorInformers).liveNodes = map[string]*v1.Node{"absent-node": quarantinedNode("absent-node", nil)}
	evaluator.config.UserNamespaces = nil
	recorder := &decisionRecorder{}

	result, err := evaluator.EvaluateEventWithDatabase(t.Context(), quarantinedEvent("absent-node"), nil, &sessionStore{},
		recorder.record)
	require.NoError(t, err)
	require.Equal(t, ActionCreateCR, result.Action)
	require.Equal(t, model.DrainMethodCustom, result.DrainDecision.GetMethod())
	require.Empty(t, result.DrainDecision.GetRuleSet())
	require.Len(t, recorder.decisions, 1)
	require.Equal(t, 1, client.existsCalls)
}

// TestEvaluateEventWithDatabase_DrainDecision_KeepsOrWithholdsTheRecord
// covers each way a pass can gain, keep, or refuse a drain decision. It also checks which node state
// label values each result moves to drain-succeeded: only a completed drain CR and DrainOverrides.Skip move any.
func TestEvaluateEventWithDatabase_DrainDecision_KeepsOrWithholdsTheRecord(t *testing.T) {
	slurmNodes := map[string]*v1.Node{
		"slurm-node": quarantinedNode("slurm-node", map[string]string{"scheduler": "slurm"}),
		"plain-node": quarantinedNode("plain-node", nil),
	}

	fromDrainCompletion := []statemanager.NVSentinelStateLabelValue{
		statemanager.QuarantinedLabelValue, statemanager.DrainingLabelValue,
		statemanager.DrainStoppedLabelValue,
	}
	fromDrainSkip := []statemanager.NVSentinelStateLabelValue{
		statemanager.QuarantinedLabelValue, statemanager.DrainStoppedLabelValue,
	}

	eventB := quarantinedEvent("any-node")
	unreadableQuarantine := labelledNode("any-node", nil)
	unreadableQuarantine.Annotations = map[string]string{common.QuarantineHealthEventAnnotationKey: "{"}

	tests := []struct {
		name           string
		nodeSelector   string
		customEnabled  bool
		otherCRDrained bool
		eventCRDrained bool
		otherCRRunning bool
		eventCRRunning bool
		namespaces     []config.UserNamespace
		nodes          map[string]*v1.Node
		liveNodes      map[string]*v1.Node
		liveErr        error
		event          model.HealthEventWithStatus
		wantAction     DrainAction
		wantMethod     string
		wantRuleSet    string
		wantRecord     bool
		wantScopeOnly  bool
		wantStopped    bool
		wantErrorType  string
		// noErrorType must not increase. Restoring a recorded stop is not a method error.
		noErrorType string
		// wantDrainSucceededFrom is empty for a result that leaves the node state label as it is.
		wantDrainSucceededFrom []statemanager.NVSentinelStateLabelValue
	}{
		{
			name:          "selector match records custom and the selector rule set name",
			nodeSelector:  "scheduler=slurm",
			customEnabled: true,
			namespaces:    []config.UserNamespace{{Name: "*", Mode: config.ModeImmediateEvict}},
			nodes:         slurmNodes,
			event:         quarantinedEvent("slurm-node"),
			wantAction:    ActionCreateCR,
			wantMethod:    model.DrainMethodCustom,
			wantRuleSet:   model.CustomDrainNodeSelectorRuleSet,
			wantRecord:    true,
		},
		{
			name:          "selector miss records built-in with an empty rule set",
			nodeSelector:  "scheduler=slurm",
			customEnabled: true,
			namespaces:    []config.UserNamespace{{Name: "*", Mode: config.ModeImmediateEvict}},
			nodes:         slurmNodes,
			event:         quarantinedEvent("plain-node"),
			wantAction:    ActionUpdateStatus,
			wantMethod:    model.DrainMethodBuiltIn,
			wantRecord:    true,
		},
		{
			name:          "unscoped custom drain records custom with an empty rule set",
			customEnabled: true,
			event:         quarantinedEvent("any-node"),
			wantAction:    ActionCreateCR,
			wantMethod:    model.DrainMethodCustom,
			wantRecord:    true,
		},
		{
			name:       "custom drain off records built-in",
			namespaces: []config.UserNamespace{{Name: "*", Mode: config.ModeImmediateEvict}},
			event:      quarantinedEvent("any-node"),
			wantAction: ActionUpdateStatus,
			wantMethod: model.DrainMethodBuiltIn,
			wantRecord: true,
		},
		{
			name:                   "node drained by another custom drain CR records only the scope",
			customEnabled:          true,
			otherCRDrained:         true,
			nodes:                  map[string]*v1.Node{"any-node": nodeQuarantinedFor(t, "any-node", otherEventID)},
			event:                  quarantinedEvent("any-node"),
			wantAction:             ActionMarkAlreadyDrained,
			wantScopeOnly:          true,
			wantDrainSucceededFrom: fromDrainCompletion,
		},
		{
			name:           "queued event B cannot start a drain after event C starts a new quarantine",
			customEnabled:  true,
			otherCRDrained: true,
			nodes:          map[string]*v1.Node{"any-node": nodeQuarantinedFor(t, "any-node", eventB.HealthEvent.Id)},
			liveNodes:      map[string]*v1.Node{"any-node": nodeQuarantinedFor(t, "any-node", "event-2")},
			event:          eventB,
			wantAction:     ActionCancel,
		},
		{
			name:          "a recorded custom drain cannot create a CR in a new quarantine with no CRs",
			customEnabled: true,
			liveNodes:     map[string]*v1.Node{"any-node": nodeQuarantinedFor(t, "any-node", otherEventID)},
			event:         eventWithDrainDecision("any-node", model.DrainMethodCustom, ""),
			wantAction:    ActionCancel,
			wantMethod:    model.DrainMethodCustom,
		},
		{
			name:           "event B starts its own drain while the cache still shows completed event A",
			customEnabled:  true,
			otherCRDrained: true,
			nodes:          map[string]*v1.Node{"any-node": nodeQuarantinedFor(t, "any-node", otherEventID)},
			liveNodes:      map[string]*v1.Node{"any-node": nodeQuarantinedFor(t, "any-node", eventB.HealthEvent.Id)},
			event:          eventB,
			wantAction:     ActionCreateCR,
			wantMethod:     model.DrainMethodCustom,
			wantRecord:     true,
		},
		{
			name:           "event is cancelled when only the cache still shows a quarantine",
			customEnabled:  true,
			otherCRDrained: true,
			nodes:          map[string]*v1.Node{"any-node": nodeQuarantinedFor(t, "any-node", otherEventID)},
			liveNodes:      map[string]*v1.Node{"any-node": labelledNode("any-node", nil)},
			event:          quarantinedEvent("any-node"),
			wantAction:     ActionCancel,
		},
		{
			name:           "completed custom drain CR of another event waits while the API server cannot be read",
			customEnabled:  true,
			otherCRDrained: true,
			nodes:          map[string]*v1.Node{"any-node": nodeQuarantinedFor(t, "any-node", otherEventID)},
			liveErr:        errors.New("server unavailable"),
			event:          eventWithDrainDecision("any-node", model.DrainMethodCustom, ""),
			wantAction:     ActionWait,
			wantMethod:     model.DrainMethodCustom,
		},
		{
			name:           "completed custom drain CR of another event waits while the quarantine annotation cannot be read",
			customEnabled:  true,
			otherCRDrained: true,
			nodes:          map[string]*v1.Node{"any-node": unreadableQuarantine},
			event:          quarantinedEvent("any-node"),
			wantAction:     ActionWait,
			wantMethod:     model.DrainMethodCustom,
			wantRecord:     true,
		},
		{
			name:                   "recorded custom drained by another custom drain CR keeps the record",
			customEnabled:          true,
			otherCRDrained:         true,
			nodes:                  map[string]*v1.Node{"any-node": nodeQuarantinedFor(t, "any-node", otherEventID)},
			event:                  eventWithDrainDecision("any-node", model.DrainMethodCustom, ""),
			wantAction:             ActionMarkAlreadyDrained,
			wantMethod:             model.DrainMethodCustom,
			wantDrainSucceededFrom: fromDrainCompletion,
		},
		{
			name:                   "completed CR of this event with no record records custom",
			customEnabled:          true,
			eventCRDrained:         true,
			event:                  quarantinedEvent("any-node"),
			wantAction:             ActionMarkAlreadyDrained,
			wantMethod:             model.DrainMethodCustom,
			wantRecord:             true,
			wantDrainSucceededFrom: fromDrainCompletion,
		},
		{
			name:                   "recorded custom whose CR completed is already drained and keeps the record",
			customEnabled:          true,
			eventCRDrained:         true,
			event:                  eventWithDrainDecision("any-node", model.DrainMethodCustom, ""),
			wantAction:             ActionMarkAlreadyDrained,
			wantMethod:             model.DrainMethodCustom,
			wantDrainSucceededFrom: fromDrainCompletion,
		},
		{
			name:           "running CR of another event waits and records custom",
			customEnabled:  true,
			otherCRRunning: true,
			event:          quarantinedEvent("any-node"),
			wantAction:     ActionWait,
			wantMethod:     model.DrainMethodCustom,
			wantRecord:     true,
		},
		{
			name:           "running CR of this event waits and keeps the record",
			customEnabled:  true,
			eventCRRunning: true,
			event:          eventWithDrainDecision("any-node", model.DrainMethodCustom, ""),
			wantAction:     ActionWait,
			wantMethod:     model.DrainMethodCustom,
		},
		{
			name:          "recorded custom is kept after the label no longer matches",
			nodeSelector:  "scheduler=slurm",
			customEnabled: true,
			namespaces:    []config.UserNamespace{{Name: "*", Mode: config.ModeImmediateEvict}},
			nodes:         slurmNodes,
			event:         eventWithDrainDecision("plain-node", model.DrainMethodCustom, model.CustomDrainNodeSelectorRuleSet),
			wantAction:    ActionCreateCR,
			wantMethod:    model.DrainMethodCustom,
			wantRuleSet:   model.CustomDrainNodeSelectorRuleSet,
		},
		{
			name:          "recorded built-in is kept after the label starts matching",
			nodeSelector:  "scheduler=slurm",
			customEnabled: true,
			namespaces:    []config.UserNamespace{{Name: "*", Mode: config.ModeImmediateEvict}},
			nodes:         slurmNodes,
			event:         eventWithDrainDecision("slurm-node", model.DrainMethodBuiltIn, ""),
			wantAction:    ActionUpdateStatus,
			wantMethod:    model.DrainMethodBuiltIn,
		},
		{
			name:          "missing node waits and records nothing",
			nodeSelector:  "scheduler=slurm",
			customEnabled: true,
			namespaces:    []config.UserNamespace{{Name: "*", Mode: config.ModeImmediateEvict}},
			event:         quarantinedEvent("absent-node"),
			wantAction:    ActionWait,
		},
		{
			name:          "recorded custom with custom drain off waits",
			namespaces:    []config.UserNamespace{{Name: "*", Mode: config.ModeImmediateEvict}},
			event:         eventWithDrainDecision("plain-node", model.DrainMethodCustom, ""),
			wantAction:    ActionWait,
			wantErrorType: metrics.ErrorTypeRecordedCustomDrainUnavailable,
		},
		{
			name:          "recorded built-in under unscoped custom drain with no pod policies waits",
			customEnabled: true,
			event:         eventWithDrainDecision("plain-node", model.DrainMethodBuiltIn, ""),
			wantAction:    ActionWait,
			wantErrorType: metrics.ErrorTypeRecordedBuiltInNoPodPolicies,
		},
		{
			name:       "recorded built-in with custom drain off and no pod policies drains as without a record",
			event:      eventWithDrainDecision("plain-node", model.DrainMethodBuiltIn, ""),
			wantAction: ActionUpdateStatus,
			wantMethod: model.DrainMethodBuiltIn,
		},
		{
			name:          "recorded unknown method waits",
			namespaces:    []config.UserNamespace{{Name: "*", Mode: config.ModeImmediateEvict}},
			event:         eventWithDrainDecision("plain-node", "Replace", ""),
			wantAction:    ActionWait,
			wantErrorType: metrics.ErrorTypeRecordedDrainMethodUnknown,
		},
		{
			name:          "recorded stop is restored and is not an unknown method",
			customEnabled: true,
			namespaces:    []config.UserNamespace{{Name: "*", Mode: config.ModeImmediateEvict}},
			nodeSelector:  "scheduler=slurm",
			nodes:         slurmNodes,
			event:         eventWithStoppedDrainDecision("slurm-node"),
			wantAction:    ActionStop,
			wantStopped:   true,
			noErrorType:   metrics.ErrorTypeRecordedDrainMethodUnknown,
		},
		{
			name:       "healthy event records nothing",
			namespaces: []config.UserNamespace{{Name: "*", Mode: config.ModeImmediateEvict}},
			event:      healthyEvent("plain-node"),
			wantAction: ActionMarkAlreadyDrained,
		},
		{
			name:                   "drain skip records nothing",
			namespaces:             []config.UserNamespace{{Name: "*", Mode: config.ModeImmediateEvict}},
			event:                  skippedEvent("plain-node"),
			wantAction:             ActionMarkAlreadyDrained,
			wantDrainSucceededFrom: fromDrainSkip,
		},
		{
			name:       "healthy event with drain skip records nothing",
			namespaces: []config.UserNamespace{{Name: "*", Mode: config.ModeImmediateEvict}},
			event:      healthySkippedEvent("plain-node"),
			wantAction: ActionMarkAlreadyDrained,
		},
		{
			name:       "terminal status records nothing",
			namespaces: []config.UserNamespace{{Name: "*", Mode: config.ModeImmediateEvict}},
			event:      terminalEvent("plain-node"),
			wantAction: ActionSkip,
		},
		{
			name:       "already drained event with a scope-only record is skipped without a repair session",
			namespaces: []config.UserNamespace{{Name: "*", Mode: config.ModeImmediateEvict}},
			event:      alreadyDrainedWithScope("plain-node"),
			wantAction: ActionSkip,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			evaluator, client := newDecisionEvaluator(t, tt.customEnabled, tt.nodeSelector, tt.namespaces, tt.nodes)
			nodeName := tt.event.HealthEvent.NodeName

			nodes := evaluator.informers.(*nodeSelectorInformers)
			nodes.liveNodes, nodes.liveErr = tt.liveNodes, tt.liveErr

			if tt.otherCRDrained {
				client.completedCRs = []string{customdrain.GenerateCRName(nodeName, otherEventID)}
			}

			if tt.eventCRDrained {
				client.completedCRs = []string{customdrain.GenerateCRName(nodeName, tt.event.HealthEvent.Id)}
				client.eventCRExists = true
				client.eventCRComplete = true
			}

			// A running CR leaves the drain of the node incomplete.
			if tt.otherCRRunning || tt.eventCRRunning {
				client.drainInProgress = true
			}

			if tt.eventCRRunning {
				client.eventCRExists = true
			}

			before := 0.0
			if tt.wantErrorType != "" {
				before = counterValue(t, metrics.ProcessingErrors, tt.wantErrorType, tt.event.HealthEvent.NodeName)
			}

			unchanged := 0.0
			if tt.noErrorType != "" {
				unchanged = counterValue(t, metrics.ProcessingErrors, tt.noErrorType, tt.event.HealthEvent.NodeName)
			}

			recorder := &decisionRecorder{}

			result, err := evaluator.EvaluateEventWithDatabase(t.Context(), tt.event, nil, &sessionStore{}, recorder.record)
			require.NoError(t, err)
			require.Equal(t, tt.wantAction, result.Action)

			if tt.wantAction == ActionCancel {
				require.Equal(t, model.Cancelled, result.Status)
				require.True(t, result.NodeDeleted)
				require.Zero(t, nodes.namespaceLists)
			}

			require.ElementsMatch(t, tt.wantDrainSucceededFrom, result.DrainSucceededFrom,
				"node state label values the result moves to drain-succeeded")

			if tt.wantRecord {
				require.Len(t, recorder.decisions, 1)
				require.Same(t, recorder.decisions[0], result.DrainDecision)
			} else {
				require.Empty(t, recorder.decisions)
			}

			switch {
			case tt.wantStopped:
				require.True(t, result.DrainDecision.GetStopped())
				require.Empty(t, result.DrainDecision.GetMethod())
			case tt.wantScopeOnly:
				require.NotNil(t, result.DrainDecision)
				require.Empty(t, result.DrainDecision.GetMethod())
				require.Nil(t, result.DrainDecision.GetScope())
			case tt.wantMethod == "":
				require.Nil(t, result.DrainDecision)
			default:
				require.Equal(t, tt.wantMethod, result.DrainDecision.GetMethod())
				require.Equal(t, tt.wantRuleSet, result.DrainDecision.GetRuleSet())
			}

			if tt.wantErrorType != "" {
				after := counterValue(t, metrics.ProcessingErrors, tt.wantErrorType, tt.event.HealthEvent.NodeName)
				require.Greater(t, after, before)
			}

			if tt.noErrorType != "" {
				after := counterValue(t, metrics.ProcessingErrors, tt.noErrorType, tt.event.HealthEvent.NodeName)
				require.Equal(t, unchanged, after)
			}
		})
	}
}

func TestEvaluateEventWithDatabase_AlreadyQuarantined_StaleDrainDoesNotCoverRunningDrain(t *testing.T) {
	const nodeName = "draining-node"

	event := alreadyQuarantinedEvent(nodeName)
	cached := nodeQuarantinedFor(t, nodeName, otherEventID)
	live := nodeQuarantinedFor(t, nodeName, event.HealthEvent.Id)
	store := &completedDrainStore{HealthEventStore: &sessionStore{}, event: datastore.HealthEventWithStatus{
		HealthEvent: &protos.HealthEvent{Id: otherEventID, NodeName: nodeName},
		HealthEventStatus: datastore.HealthEventStatus{
			UserPodsEvictionStatus: datastore.OperationStatus{Status: datastore.StatusSucceeded},
		},
	}}

	evaluator, client := newDecisionEvaluator(t, true, "", nil, map[string]*v1.Node{nodeName: cached})
	evaluator.informers.(*nodeSelectorInformers).liveNodes = map[string]*v1.Node{nodeName: live}
	client.drainInProgress = true
	recorder := &decisionRecorder{}

	result, err := evaluator.EvaluateEventWithDatabase(t.Context(), event, nil, store, recorder.record)
	require.NoError(t, err)
	require.Equal(t, ActionWait, result.Action)
	require.Equal(t, 1, client.existsCalls, "the running CR makes the event wait")
	require.Equal(t, model.DrainMethodCustom, result.DrainDecision.GetMethod())
}

// TestEvaluateEventWithDatabase_CustomDrain_ReportOfListedFault covers an event that the quarantine annotation does not
// list by its ID. A stop rule stopped the first report, and its label is gone, so no drain covers the event.
func TestEvaluateEventWithDatabase_CustomDrain_ReportOfListedFault(t *testing.T) {
	const nodeName = "repeat-node"

	listedAt := time.Date(2027, time.January, 1, 8, 0, 0, 0, time.UTC)
	listed := &protos.HealthEvent{Id: otherEventID, NodeName: nodeName, GeneratedTimestamp: timestamppb.New(listedAt)}

	tests := []struct {
		name       string
		quarantine any
		reportedAt time.Time
		wantAction DrainAction
	}{
		{
			name:       "repeat report starts its own drain",
			quarantine: []*protos.HealthEvent{listed},
			reportedAt: listedAt.Add(time.Minute),
			wantAction: ActionCreateCR,
		},
		{
			name:       "report of an earlier quarantine is cancelled",
			quarantine: []*protos.HealthEvent{listed},
			reportedAt: listedAt.Add(-time.Minute),
			wantAction: ActionCancel,
		},
		{
			name:       "event listed without an ID starts its own drain",
			quarantine: []*protos.HealthEvent{{NodeName: nodeName, GeneratedTimestamp: timestamppb.New(listedAt)}},
			reportedAt: listedAt,
			wantAction: ActionCreateCR,
		},
		{
			name:       "event in an annotation of the old format starts its own drain",
			quarantine: &protos.HealthEvent{NodeName: nodeName, GeneratedTimestamp: timestamppb.New(listedAt)},
			reportedAt: listedAt,
			wantAction: ActionCreateCR,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			raw, err := json.Marshal(tt.quarantine)
			require.NoError(t, err)

			node := labelledNode(nodeName, nil)
			node.Annotations = map[string]string{common.QuarantineHealthEventAnnotationKey: string(raw)}
			evaluator, _ := newDecisionEvaluator(t, true, "", nil, map[string]*v1.Node{nodeName: node})

			event := alreadyQuarantinedEvent(nodeName)
			event.HealthEvent.GeneratedTimestamp = timestamppb.New(tt.reportedAt)
			store := &completedDrainStore{HealthEventStore: &sessionStore{}, event: datastore.HealthEventWithStatus{
				HealthEvent: listed,
				HealthEventStatus: datastore.HealthEventStatus{
					UserPodsEvictionStatus: datastore.OperationStatus{Status: datastore.Stopped},
				},
			}}

			result, err := evaluator.EvaluateEventWithDatabase(t.Context(), event, nil, store, (&decisionRecorder{}).record)
			require.NoError(t, err)
			require.Equal(t, tt.wantAction, result.Action)
		})
	}
}

// TestEvaluateEventWithDatabase_AlreadyDrained_RecordsScopeOnly
// checks the annotation path that marks an event AlreadyDrained before a method is chosen.
// The event records the covered scope without a method. It moves only a drain-stopped label,
// which can remain when this write wins a race with a stop.
func TestEvaluateEventWithDatabase_AlreadyDrained_RecordsScopeOnly(t *testing.T) {
	const nodeName = "already-drained-node"

	previous := &protos.HealthEvent{Id: "earlier-event", NodeName: nodeName, Agent: "test", CheckName: "gpu"}
	events := annotation.NewHealthEventsAnnotationMap()
	events.Events[annotation.CreateEventKeyForEntity(previous, nil)] = previous
	raw, err := events.MarshalJSON()
	require.NoError(t, err)

	nodes := map[string]*v1.Node{
		nodeName: {
			ObjectMeta: metav1.ObjectMeta{
				Name: nodeName,
				Annotations: map[string]string{
					common.QuarantineHealthEventAnnotationKey: string(raw),
				},
			},
		},
	}
	evaluator, _ := newDecisionEvaluator(t, false, "", []config.UserNamespace{
		{Name: "*", Mode: config.ModeImmediateEvict},
	}, nodes)

	quarantineStatus := datastore.Quarantined
	store := &completedDrainStore{event: datastore.HealthEventWithStatus{
		HealthEvent: previous,
		HealthEventStatus: datastore.HealthEventStatus{
			NodeQuarantined:        &quarantineStatus,
			UserPodsEvictionStatus: datastore.OperationStatus{Status: datastore.StatusSucceeded},
		},
	}}

	evaluator.config.PartialDrainEnabled = true

	event := quarantinedEvent(nodeName)
	event.HealthEventStatus.NodeQuarantined = string(model.AlreadyQuarantined)
	event.HealthEvent.RecommendedAction = protos.RecommendedAction_COMPONENT_RESET
	event.HealthEvent.EntitiesImpacted = []*protos.Entity{{
		EntityType:  "GPU_UUID",
		EntityValue: "GPU-0",
	}}

	recorder := &decisionRecorder{}

	result, err := evaluator.EvaluateEventWithDatabase(t.Context(), event, nil, store, recorder.record)
	require.NoError(t, err)
	require.Equal(t, ActionMarkAlreadyDrained, result.Action)
	require.Equal(t, coveredDrainWithoutDecisionFrom, result.DrainSucceededFrom)
	require.Empty(t, recorder.decisions)
	require.NotNil(t, result.DrainDecision)
	require.Empty(t, result.DrainDecision.GetMethod())
	require.Equal(t, "GPU_UUID", result.DrainDecision.GetScope().GetEntityType())
	require.Equal(t, "GPU-0", result.DrainDecision.GetScope().GetEntityValue())
}

// TestEvaluateEventWithDatabase_NewBuiltInDecision_StoresBeforePodChecks keeps the pod checks,
// which can force-delete pods, behind the store of the decision in the same pass.
func TestEvaluateEventWithDatabase_NewBuiltInDecision_StoresBeforePodChecks(t *testing.T) {
	podInformers := &nodeSelectorInformers{nodes: map[string]*v1.Node{"plain-node": quarantinedNode("plain-node", nil)}}
	cfg := config.TomlConfig{
		SystemNamespaces: "kube-*",
		UserNamespaces:   []config.UserNamespace{{Name: "*", Mode: config.ModeImmediateEvict}},
	}
	evaluator, err := NewNodeDrainEvaluator(cfg, podInformers, nil)
	require.NoError(t, err)

	podChecksAtStore := -1
	recordDecision := func(context.Context, *protos.DrainDecision) error {
		podChecksAtStore = podInformers.podChecks
		return nil
	}

	result, err := evaluator.EvaluateEventWithDatabase(t.Context(), quarantinedEvent("plain-node"), nil, &sessionStore{},
		recordDecision)
	require.NoError(t, err)
	require.Equal(t, ActionUpdateStatus, result.Action)
	require.Equal(t, model.DrainMethodBuiltIn, result.DrainDecision.GetMethod())
	require.Zero(t, podChecksAtStore, "no pod check may run before the decision is stored")
	require.Positive(t, podInformers.podChecks, "the same pass runs the pod checks after the store")
}

// TestEvaluateEventWithDatabase_NewDecision_RecordsPartialDrainScope records the entity of a partial
// drain as the scope, and no scope for a drain of the full node.
func TestEvaluateEventWithDatabase_NewDecision_RecordsPartialDrainScope(t *testing.T) {
	gpu := &protos.Entity{EntityType: "GPU_UUID", EntityValue: "GPU-123"}

	tests := []struct {
		name          string
		customEnabled bool
		partialDrain  bool
		action        protos.RecommendedAction
		wantScope     *protos.Entity
	}{
		{"built-in partial drain", false, true, protos.RecommendedAction_COMPONENT_RESET, gpu},
		{"custom partial drain", true, true, protos.RecommendedAction_COMPONENT_RESET, gpu},
		{"partial drain off drains the full node", false, false, protos.RecommendedAction_COMPONENT_RESET, nil},
		{"other recommended action drains the full node", false, true, protos.RecommendedAction_RESTART_VM, nil},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var namespaces []config.UserNamespace
			if !tt.customEnabled {
				namespaces = []config.UserNamespace{{Name: "*", Mode: config.ModeImmediateEvict}}
			}

			evaluator, _ := newDecisionEvaluator(t, tt.customEnabled, "", namespaces, nil)
			evaluator.config.PartialDrainEnabled = tt.partialDrain

			event := quarantinedEvent("plain-node")
			event.HealthEvent.RecommendedAction = tt.action
			event.HealthEvent.EntitiesImpacted = []*protos.Entity{gpu}
			recorder := &decisionRecorder{}

			_, err := evaluator.EvaluateEventWithDatabase(t.Context(), event, nil, &sessionStore{}, recorder.record)
			require.NoError(t, err)
			require.Len(t, recorder.decisions, 1)

			if tt.wantScope == nil {
				require.Nil(t, recorder.decisions[0].GetScope())
			} else {
				require.Equal(t, tt.wantScope.GetEntityType(), recorder.decisions[0].GetScope().GetEntityType())
				require.Equal(t, tt.wantScope.GetEntityValue(), recorder.decisions[0].GetScope().GetEntityValue())
			}
		})
	}
}

// TestEvaluateEventWithDatabase_RecordedDecision_KeepsRecordedScope drains the recorded scope after
// partialDrainEnabled changes, in both directions.
func TestEvaluateEventWithDatabase_RecordedDecision_KeepsRecordedScope(t *testing.T) {
	gpu := &protos.Entity{EntityType: "GPU_UUID", EntityValue: "GPU-123"}

	tests := []struct {
		name          string
		recordedScope *protos.Entity
		partialDrain  bool
		entities      []*protos.Entity
		wantEntity    *protos.Entity
	}{
		{
			name:          "partial drain stays partial after partialDrainEnabled turns off",
			recordedScope: gpu,
			entities:      []*protos.Entity{gpu},
			wantEntity:    gpu,
		},
		{
			name:         "full drain stays full after partialDrainEnabled turns on",
			partialDrain: true,
			entities:     []*protos.Entity{gpu},
		},
		{
			name:         "full drain does not fail when the entity no longer supports a partial drain",
			partialDrain: true,
			entities:     []*protos.Entity{{EntityType: "PCI", EntityValue: "0000:03:00"}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			evaluator, _ := newDecisionEvaluator(t, true, "", nil, nil)
			evaluator.config.PartialDrainEnabled = tt.partialDrain

			event := eventWithDrainDecision("plain-node", model.DrainMethodCustom, "")
			event.HealthEventStatus.DrainDecision.Scope = tt.recordedScope
			event.HealthEvent.RecommendedAction = protos.RecommendedAction_COMPONENT_RESET
			event.HealthEvent.EntitiesImpacted = tt.entities
			recorder := &decisionRecorder{}

			result, err := evaluator.EvaluateEventWithDatabase(t.Context(), event, nil, &sessionStore{}, recorder.record)
			require.NoError(t, err)
			require.Equal(t, ActionCreateCR, result.Action)
			require.Empty(t, recorder.decisions)

			if tt.wantEntity == nil {
				require.Nil(t, result.PartialDrainEntity)
			} else {
				require.Equal(t, tt.wantEntity.GetEntityType(), result.PartialDrainEntity.GetEntityType())
				require.Equal(t, tt.wantEntity.GetEntityValue(), result.PartialDrainEntity.GetEntityValue())
			}
		})
	}
}

// TestEvaluateEventWithDatabase_DecisionNotStored_ReturnsNoAction stops the pass when the new
// decision cannot be stored, so neither drain path acts on an unrecorded decision.
func TestEvaluateEventWithDatabase_DecisionNotStored_ReturnsNoAction(t *testing.T) {
	writeErr := errors.New("injected write failure")

	tests := []struct {
		name          string
		customEnabled bool
		recorder      *decisionRecorder
		wantCause     error
	}{
		{name: "built-in write failure", recorder: &decisionRecorder{err: writeErr}, wantCause: writeErr},
		{
			name:          "custom write failure",
			customEnabled: true,
			recorder:      &decisionRecorder{err: writeErr},
			wantCause:     writeErr,
		},
		{name: "no recorder"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var namespaces []config.UserNamespace
			if !tt.customEnabled {
				namespaces = []config.UserNamespace{{Name: "*", Mode: config.ModeImmediateEvict}}
			}

			evaluator, _ := newDecisionEvaluator(t, tt.customEnabled, "", namespaces, nil)
			podInformers := evaluator.informers.(*nodeSelectorInformers)

			var recordDecision RecordDrainDecisionFunc
			if tt.recorder != nil {
				recordDecision = tt.recorder.record
			}

			result, err := evaluator.EvaluateEventWithDatabase(t.Context(), quarantinedEvent("plain-node"), nil, &sessionStore{},
				recordDecision)
			require.ErrorIs(t, err, ErrDrainDecisionNotRecorded)

			if tt.wantCause != nil {
				require.ErrorIs(t, err, tt.wantCause)
			}

			require.Nil(t, result)
			require.Zero(t, podInformers.podChecks)
		})
	}
}

// newDecisionEvaluator builds an evaluator with custom drain on or off. The returned client is nil
// when custom drain is off.
func newDecisionEvaluator(t *testing.T, customEnabled bool, nodeSelector string,
	namespaces []config.UserNamespace, nodes map[string]*v1.Node) (*NodeDrainEvaluator, *countingCustomDrainClient) {
	t.Helper()

	cfg := config.TomlConfig{
		SystemNamespaces:              "kube-*",
		UserNamespaces:                namespaces,
		PartialRemediationEntityTypes: modeltest.GPUEntityTypes(),
		CustomDrain: config.CustomDrainConfig{
			Enabled:               customEnabled,
			NodeSelector:          nodeSelector,
			TemplateMountPath:     "/etc/drain-template",
			TemplateFileName:      "drain-template.yaml",
			Namespace:             "nvsentinel",
			ApiGroup:              "nvsentinel.nvidia.com",
			Version:               "v1alpha1",
			Kind:                  "DrainRequest",
			StatusConditionType:   "DrainComplete",
			StatusConditionStatus: "True",
		},
	}

	var client *countingCustomDrainClient
	var drainClient CustomDrainClientInterface

	if customEnabled {
		client = &countingCustomDrainClient{}
		drainClient = client
	}

	if nodes == nil {
		nodes = map[string]*v1.Node{
			"plain-node": quarantinedNode("plain-node", nil),
			"any-node":   quarantinedNode("any-node", nil),
		}
	}

	evaluator, err := NewNodeDrainEvaluator(cfg, &nodeSelectorInformers{nodes: nodes}, drainClient)
	require.NoError(t, err)

	return evaluator.(*NodeDrainEvaluator), client
}

func eventWithDrainDecision(nodeName, method, ruleSet string) model.HealthEventWithStatus {
	event := quarantinedEvent(nodeName)
	event.HealthEventStatus.DrainDecision = &protos.DrainDecision{Method: method, RuleSet: ruleSet}

	return event
}

// alreadyDrainedWithScope is an event that finished as AlreadyDrained and kept only a scope.
func alreadyDrainedWithScope(nodeName string) model.HealthEventWithStatus {
	event := quarantinedEvent(nodeName)
	event.HealthEventStatus.UserPodsEvictionStatus.Status = string(model.AlreadyDrained)
	event.HealthEventStatus.DrainDecision = &protos.DrainDecision{
		Scope: &protos.Entity{EntityType: "GPU_UUID", EntityValue: "GPU-0"},
	}

	return event
}

// eventWithStoppedDrainDecision carries a stop, which has no method.
func eventWithStoppedDrainDecision(nodeName string) model.HealthEventWithStatus {
	event := quarantinedEvent(nodeName)
	event.HealthEventStatus.DrainDecision = &protos.DrainDecision{Stopped: true}

	return event
}

func healthyEvent(nodeName string) model.HealthEventWithStatus {
	event := quarantinedEvent(nodeName)
	event.HealthEvent.IsHealthy = true

	return event
}

func skippedEvent(nodeName string) model.HealthEventWithStatus {
	event := quarantinedEvent(nodeName)
	event.HealthEvent.DrainOverrides = &protos.BehaviourOverrides{Skip: true}

	return event
}

// healthySkippedEvent is a healthy event that still carries DrainOverrides.Skip.
func healthySkippedEvent(nodeName string) model.HealthEventWithStatus {
	event := skippedEvent(nodeName)
	event.HealthEvent.IsHealthy = true

	return event
}

func terminalEvent(nodeName string) model.HealthEventWithStatus {
	event := quarantinedEvent(nodeName)
	event.HealthEventStatus.UserPodsEvictionStatus.Status = string(model.StatusSucceeded)

	return event
}

func counterValue(t *testing.T, counterVec *prometheus.CounterVec, labelValues ...string) float64 {
	t.Helper()

	counter, err := counterVec.GetMetricWithLabelValues(labelValues...)
	require.NoError(t, err)

	metric := &dto.Metric{}
	require.NoError(t, counter.Write(metric))

	return metric.GetCounter().GetValue()
}

// completedDrainStore answers the already-drained lookup with one finished drain.
type completedDrainStore struct {
	datastore.HealthEventStore
	event datastore.HealthEventWithStatus
}

func (s *completedDrainStore) FindHealthEventsByQuery(context.Context,
	datastore.QueryBuilder) ([]datastore.HealthEventWithStatus, error) {
	return []datastore.HealthEventWithStatus{s.event}, nil
}

// TestEvaluateEventWithDatabase_ScopedActionWithoutEntity_ReturnsErrorForRetry checks that an event whose
// scoped action has no entity of the configured type is retried, not marked Failed, so a fix to
// scopedActions lets the drain continue.
func TestEvaluateEventWithDatabase_ScopedActionWithoutEntity_ReturnsErrorForRetry(t *testing.T) {
	evaluator := &NodeDrainEvaluator{config: config.TomlConfig{
		PartialDrainEnabled: true, PartialRemediationEntityTypes: modeltest.GPUEntityTypes(),
	}, informers: &nodeSelectorInformers{nodes: map[string]*v1.Node{"node-1": labelledNode("node-1", nil)}}}
	event := quarantinedEvent("node-1")
	event.HealthEvent.RecommendedAction = protos.RecommendedAction_COMPONENT_RESET
	event.HealthEvent.EntitiesImpacted = []*protos.Entity{{EntityType: "NIC", EntityValue: "eth0"}}

	recorder := &decisionRecorder{}

	result, err := evaluator.EvaluateEventWithDatabase(t.Context(), event, nil, &sessionStore{}, recorder.record)
	require.Error(t, err)
	require.Nil(t, result)
	require.Empty(t, recorder.decisions)
}
