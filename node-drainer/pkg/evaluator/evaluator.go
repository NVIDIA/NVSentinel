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

package evaluator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"go.opentelemetry.io/otel/attribute"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"

	"github.com/nvidia/nvsentinel/commons/pkg/drain"
	"github.com/nvidia/nvsentinel/commons/pkg/quarantinesession"
	"github.com/nvidia/nvsentinel/commons/pkg/ruleset"
	"github.com/nvidia/nvsentinel/commons/pkg/statemanager"
	"github.com/nvidia/nvsentinel/commons/pkg/tracing"
	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/common"
	annotation "github.com/nvidia/nvsentinel/fault-quarantine/pkg/healthEventsAnnotation"
	"github.com/nvidia/nvsentinel/node-drainer/pkg/config"
	"github.com/nvidia/nvsentinel/node-drainer/pkg/customdrain"
	"github.com/nvidia/nvsentinel/node-drainer/pkg/metrics"
	"github.com/nvidia/nvsentinel/node-drainer/pkg/queue"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
	"github.com/nvidia/nvsentinel/store-client/pkg/utils"
)

const (
	customDrainPollInterval = 30 * time.Second
)

// The node state label values an AlreadyDrained result moves to drain-succeeded. A drain CR that completed
// replaces draining, quarantined when the draining write did not land, or drain-stopped from an earlier event.
// DrainOverrides.Skip drains nothing, so it replaces quarantined or drain-stopped. A draining label there
// belongs to the drain of another event.
var (
	customDrainCompletedFrom = []statemanager.NVSentinelStateLabelValue{
		statemanager.QuarantinedLabelValue, statemanager.DrainingLabelValue,
		statemanager.DrainStoppedLabelValue,
	}
	drainSkippedFrom = []statemanager.NVSentinelStateLabelValue{
		statemanager.QuarantinedLabelValue, statemanager.DrainStoppedLabelValue,
	}
	coveredDrainWithoutDecisionFrom = []statemanager.NVSentinelStateLabelValue{
		statemanager.DrainStoppedLabelValue,
	}
)

// DrainScope distinguishes a whole-node drain from one scoped to a single entity. It is used
// as a metric label, so it is a small fixed set rather than a free-form string.
type DrainScope string

const (
	DrainScopeFull    DrainScope = "full"
	DrainScopePartial DrainScope = "partial"
)

// NewNodeDrainEvaluator compiles pod drain policies and creates a drain evaluator.
// It returns an error when a configured pod drain policy is invalid.
func NewNodeDrainEvaluator(
	cfg config.TomlConfig,
	informers InformersInterface,
	customDrainClient CustomDrainClientInterface,
) (DrainEvaluator, error) {
	policies, err := config.CompilePodDrainPolicies(cfg.PodDrainPolicies)
	if err != nil {
		return nil, fmt.Errorf("compile pod drain policies: %w", err)
	}

	customDrainNodes, err := config.CompileCustomDrainNodeSelector(cfg.CustomDrain)
	if err != nil {
		return nil, fmt.Errorf("compile custom drain node selector: %w", err)
	}

	stopRules, methodRules, err := compileDrainRuleSets(cfg.RuleSets)
	if err != nil {
		return nil, err
	}

	metrics.RuleSets.Init(append(stopRules.Names(), methodRules.Names()...)...)

	return &NodeDrainEvaluator{
		config:            cfg,
		informers:         informers,
		customDrainClient: customDrainClient,
		podPolicies:       policies,
		customDrainNodes:  customDrainNodes,
		stopRules:         stopRules,
		methodRules:       methodRules,
		knownRuleSets:     knownRuleSetNames(cfg),
	}, nil
}

// compileDrainRuleSets compiles stop rule sets and method rule sets separately.
// Stop rule sets are evaluated first, whatever their priority. A rule set that sets
// both stop and method is compiled with the stop rule sets, so it cannot drain.
func compileDrainRuleSets(ruleSets []config.DrainRuleSet) (
	*ruleset.Evaluator[config.DrainRuleSet], *ruleset.Evaluator[config.DrainRuleSet], error,
) {
	stopList, methodList := splitDrainRuleSets(ruleSets)

	stopRules, err := ruleset.Compile(stopList)
	if err != nil {
		return nil, nil, fmt.Errorf("compile stop rule sets: %w", err)
	}

	methodRules, err := ruleset.Compile(methodList)
	if err != nil {
		return nil, nil, fmt.Errorf("compile method rule sets: %w", err)
	}

	return stopRules, methodRules, nil
}

// splitDrainRuleSets separates rule sets that select a method from the rest.
// A rule set that also stops stays with the stop rule sets.
func splitDrainRuleSets(ruleSets []config.DrainRuleSet) (stop, method []config.DrainRuleSet) {
	for _, ruleSet := range ruleSets {
		if ruleSet.Drain != nil && ruleSet.Drain.IsMethod() && !ruleSet.Drain.Stopped() {
			method = append(method, ruleSet)

			continue
		}

		stop = append(stop, ruleSet)
	}

	return stop, method
}

// knownRuleSetNames names every configured rule set, including a disabled one.
func knownRuleSetNames(cfg config.TomlConfig) map[string]struct{} {
	names := make(map[string]struct{}, len(cfg.RuleSets))

	for _, ruleSet := range cfg.RuleSets {
		if ruleSet.Name == "" {
			continue
		}

		names[ruleSet.Name] = struct{}{}
	}

	return names
}

// EvaluateEvent method has been removed - use EvaluateEventWithDatabase instead

// checkPreconditions returns an early result if the event should not proceed
// to full drain evaluation. Returns nil if evaluation should continue.
func checkPreconditions(ctx context.Context, healthEvent model.HealthEventWithStatus) *DrainActionResult {
	nodeName := healthEvent.HealthEvent.NodeName

	if healthEvent.HealthEventStatus == nil {
		slog.WarnContext(ctx, "HealthEventStatus is nil, cannot evaluate event", "node", nodeName)
		return &DrainActionResult{Action: ActionWait, WaitDelay: time.Minute}
	}

	statusStr := healthEvent.HealthEventStatus.NodeQuarantined
	if statusStr == "" || statusStr == string(model.UnQuarantined) {
		return &DrainActionResult{Action: ActionSkip}
	}

	if healthEvent.HealthEventStatus.UserPodsEvictionStatus == nil {
		slog.WarnContext(ctx, "HealthEventStatus is missing UserPodsEvictionStatus", "node", nodeName)
		return &DrainActionResult{Action: ActionWait, WaitDelay: time.Minute}
	}

	if isTerminalStatus(model.Status(healthEvent.HealthEventStatus.UserPodsEvictionStatus.Status)) {
		slog.InfoContext(ctx, "Event for node is in terminal state, skipping", "node", nodeName)
		return &DrainActionResult{Action: ActionSkip}
	}

	if healthEvent.HealthEvent.IsHealthy {
		return &DrainActionResult{Action: ActionMarkAlreadyDrained, Status: model.AlreadyDrained}
	}

	// Honor DrainOverrides.Skip: mark drain as already completed so
	// fault-remediation can proceed immediately without waiting for pods.
	// This is used by ergatos debug events where drain is intentionally
	// skipped to test the Slack notification pipeline.
	if healthEvent.HealthEvent.DrainOverrides != nil &&
		healthEvent.HealthEvent.DrainOverrides.Skip {
		slog.InfoContext(ctx, "DrainOverrides.Skip is true, skipping drain for node",
			"node", nodeName)

		return &DrainActionResult{
			Action:             ActionMarkAlreadyDrained,
			Status:             model.AlreadyDrained,
			DrainSucceededFrom: drainSkippedFrom,
		}
	}

	return nil
}

// EvaluateEventWithDatabase evaluates using the new database-agnostic interface
func (e *NodeDrainEvaluator) EvaluateEventWithDatabase(ctx context.Context, healthEvent model.HealthEventWithStatus,
	database queue.DataStore, healthEventStore datastore.HealthEventStore,
	recordDecision RecordDrainDecisionFunc) (*DrainActionResult, error) {
	if result := checkPreconditions(ctx, healthEvent); result != nil {
		return result, nil
	}

	nodeName := healthEvent.HealthEvent.NodeName
	statusStr := healthEvent.HealthEventStatus.NodeQuarantined

	if e.nodeDeleted(ctx, nodeName) {
		return deletedNodeResult(ctx, nodeName), nil
	}

	// The event has no entity for its scoped action. Return the error so the queue retries the event with
	// backoff: a fix to scopedActions lets the drain continue. A terminal Failed status would end the drain.
	partialDrainEntity, err := e.eventDrainScope(healthEvent)
	if err != nil {
		return nil, fmt.Errorf("failed to find the partial drain entity for node %s: %w", nodeName, err)
	}

	result, stopErr := e.evaluateStopAndQuarantine(ctx, statusStr, healthEvent, partialDrainEntity, recordDecision)
	if stopErr != nil || result != nil {
		return result, stopErr
	}

	result = e.handleAlreadyQuarantined(ctx, statusStr, healthEvent, partialDrainEntity, healthEventStore)
	if result != nil {
		return result, nil
	}

	decision, isNewDecision, retry, err := e.selectDatabaseDrainMethod(ctx, healthEvent, partialDrainEntity,
		healthEventStore)
	if err != nil {
		return nil, err
	}

	if retry != nil {
		return retry, nil
	}

	if isNewDecision {
		return e.recordAndEvaluateNewDecision(ctx, decision, healthEvent, partialDrainEntity, recordDecision)
	}

	return e.evaluateRecordedDrainMethod(ctx, decision, healthEvent, partialDrainEntity)
}

// evaluateStopAndQuarantine runs the checks that must happen in this order before a drain. A
// recorded stop is restored first and reads no node. An event whose node has no quarantine
// annotation belongs to a quarantine that already ended, so it is cancelled before the stop check,
// and a matching stop rule does not record Stopped for a node that is no longer quarantined.
func (e *NodeDrainEvaluator) evaluateStopAndQuarantine(ctx context.Context, statusStr string,
	healthEvent model.HealthEventWithStatus, partialDrainEntity *protos.Entity,
	recordDecision RecordDrainDecisionFunc) (*DrainActionResult, error) {
	if result := restoreStop(healthEvent, partialDrainEntity); result != nil {
		return result, nil
	}

	snapshot := e.newPassNode(ctx, healthEvent)

	if result := e.cancelStaleQuarantine(ctx, statusStr, healthEvent, snapshot); result != nil {
		return result, nil
	}

	return e.evaluateStop(ctx, healthEvent, partialDrainEntity, recordDecision, snapshot)
}

// restoreStop returns the recorded stop of the event. It runs before the quarantine check and the
// covered-drain check, so a retry after a failed status write keeps the stop. A stopped event
// stays stopped, even if its quarantine ended.
func restoreStop(healthEvent model.HealthEventWithStatus, partialDrainEntity *protos.Entity) *DrainActionResult {
	recordedDecision := healthEvent.HealthEventStatus.GetDrainDecision()
	if !recordedDecision.GetStopped() {
		return nil
	}

	return stopResult(partialDrainEntity, recordedDecision)
}

// newPassNode returns the node that the quarantine check and the stop rule sets of one pass read.
// When the stop rule sets run, both read one live copy. A cached quarantine annotation with a live
// node that lost its stop label looks like an active quarantine with no stop, and the node drains
// after it recovered. Otherwise the quarantine check reads the cache. An event with a stored
// decision does not run the stop rule sets, and its drain must not wait for a live read.
func (e *NodeDrainEvaluator) newPassNode(ctx context.Context, healthEvent model.HealthEventWithStatus) *passNode {
	nodeName := healthEvent.HealthEvent.NodeName

	if e.runsStopRules(healthEvent) {
		return e.livePassNode(ctx, nodeName)
	}

	return e.cachedNode(nodeName)
}

// livePassNode returns a passNode that reads the node from the API server.
func (e *NodeDrainEvaluator) livePassNode(ctx context.Context, nodeName string) *passNode {
	return &passNode{live: true, read: func() (*v1.Node, error) { return e.liveNode(ctx, nodeName) }}
}

// liveNode reads the node from the API server.
func (e *NodeDrainEvaluator) liveNode(ctx context.Context, nodeName string) (*v1.Node, error) {
	readCtx, cancel := context.WithTimeout(ctx, liveNodeReadTimeout)
	defer cancel()

	return e.informers.GetLiveNode(readCtx, nodeName)
}

// cachedNode returns a passNode that reads the node from the informer cache.
func (e *NodeDrainEvaluator) cachedNode(nodeName string) *passNode {
	return &passNode{read: func() (*v1.Node, error) { return e.informers.GetNode(nodeName) }}
}

// liveNodeReadTimeout bounds the API server read of the live node. One worker drains every node,
// so a read that does not answer would hold the whole queue. A read that times out waits like any
// failed read, and the queue retries the event.
var liveNodeReadTimeout = 5 * time.Second

// passNode reads the node at most once, so the quarantine check and the stop rule sets of a pass
// see the same copy.
type passNode struct {
	read func() (*v1.Node, error)
	// live is true when read asks the API server, and false when it reads the cache.
	live bool
	node *v1.Node
	err  error
	done bool
}

func (n *passNode) get() (*v1.Node, error) {
	if !n.done {
		n.node, n.err = n.read()
		n.done = true
	}

	return n.node, n.err
}

// runsStopRules reports whether this pass evaluates the stop rule sets: they are configured, and
// the event has no stored decision to keep.
func (e *NodeDrainEvaluator) runsStopRules(healthEvent model.HealthEventWithStatus) bool {
	return e.stopRules != nil && len(e.stopRules.Names()) > 0 &&
		healthEvent.HealthEventStatus.GetDrainDecision() == nil
}

// cancelStaleQuarantine cancels an event whose node has no quarantine annotation. fault-quarantine
// removes that annotation when the last fault recovers, and a new Node that takes the name of a
// deleted node starts without it. The check runs before the stop rule sets, so a matching stop
// does not record Stopped for a quarantine that has already ended. A missing node waits, as it
// does for customDrain.nodeSelector.
//
// The annotation lists the open faults, not the events of the quarantine. An event that recovers
// leaves it while another fault keeps the node quarantined, and its drain continues. So the check
// is that the annotation exists, not that it names the event.
//
// fault-quarantine writes the annotation before it records Quarantined or AlreadyQuarantined, so
// only the cache can miss it. When the cache shows no node or no annotation, the API server
// decides. A DrainRequest of the event names the node, and a plugin would drain the new one, so
// the cancellation deletes the DrainRequest and ends the node's drain, as for a deleted node.
//
// Known limit: a cached annotation is trusted. While the Node watch lags, the cache can still
// show the deleted node with its annotation. The drain then goes on by name and can evict pods of
// the new Node until the cache gets it. Kubernetes mode has the same limit (startPass). A live read
// on each pass would close it, but the drain of an event with a stored decision does not wait for
// a live read (newPassNode).
func (e *NodeDrainEvaluator) cancelStaleQuarantine(ctx context.Context, statusStr string,
	healthEvent model.HealthEventWithStatus, snapshot *passNode) *DrainActionResult {
	if statusStr != string(model.Quarantined) && statusStr != string(model.AlreadyQuarantined) {
		return nil
	}

	nodeName := healthEvent.HealthEvent.NodeName

	node, err := snapshot.get()
	if !snapshot.live && (err != nil || !hasQuarantineAnnotation(node)) {
		node, err = e.liveNode(ctx, nodeName)
	}

	if err != nil {
		slog.ErrorContext(ctx, "Failed to get node to check the quarantine annotation, retrying",
			"node", nodeName,
			"error", err)

		return &DrainActionResult{Action: ActionWait, WaitDelay: time.Minute}
	}

	if hasQuarantineAnnotation(node) {
		return nil
	}

	slog.InfoContext(ctx, "Cancelling stale event with no active quarantine annotation",
		"node", nodeName,
		"nodeQuarantined", statusStr)

	return staleQuarantineResult()
}

func staleQuarantineResult() *DrainActionResult {
	return &DrainActionResult{Action: ActionCancel, Status: model.Cancelled, NodeDeleted: true}
}

func hasQuarantineAnnotation(node *v1.Node) bool {
	_, ok := node.Annotations[common.QuarantineHealthEventAnnotationKey]

	return ok
}

// evaluateStop runs the stop rule sets for an event that has no recorded decision.
// No configured rule set means there is nothing to stop. The rules read the live node, not the
// cache: fault-quarantine can add the label a rule reads in the same update that quarantines the
// node, and the cache can still miss that update when the event arrives. A decision is stored
// once, so a stale read would drain the node for good. A node that cannot be read waits and is
// not counted as a rule error, because the rule did not run. A rule that cannot be evaluated
// returns an error, so the queue retries and nothing is recorded. A match does not drain.
// A match stores the stop before it returns, as a new drain method is stored before the drain.
// The reconciler then changes the state label, and a rule can read that label. A retry after a
// later failure restores the stored stop and does not evaluate the rule sets again.
func (e *NodeDrainEvaluator) evaluateStop(ctx context.Context, healthEvent model.HealthEventWithStatus,
	partialDrainEntity *protos.Entity, recordDecision RecordDrainDecisionFunc,
	snapshot *passNode) (*DrainActionResult, error) {
	if !e.runsStopRules(healthEvent) {
		return nil, nil
	}

	nodeName := healthEvent.HealthEvent.NodeName

	node, err := snapshot.get()
	if err != nil {
		slog.ErrorContext(ctx, "Failed to get node to evaluate stop rule sets, retrying",
			"node", nodeName,
			"error", err)

		return &DrainActionResult{Action: ActionWait, WaitDelay: time.Minute}, nil
	}

	winner, matched, evalErr := e.stopRules.Evaluate(ruleset.Input{
		Event: healthEvent.HealthEvent,
		Node:  node,
	})
	ruleset.Observe(metrics.RuleSets, winner, matched, evalErr)

	if evalErr != nil {
		slog.ErrorContext(ctx, "Stop rule set evaluation failed",
			"node", nodeName,
			"error", evalErr)

		return nil, fmt.Errorf("evaluate stop rule sets for node %s: %w", nodeName, evalErr)
	}

	if !matched {
		return nil, nil
	}

	slog.InfoContext(ctx, "Stop rule set matched, drain will not run",
		"node", nodeName,
		"ruleSet", winner.Common().Name)

	decision := &protos.DrainDecision{
		RuleSet: winner.Common().Name,
		Stopped: true,
		Scope:   partialDrainEntity,
	}

	if err := storeDrainDecision(ctx, recordDecision, decision, nodeName); err != nil {
		return nil, err
	}

	return stopResult(partialDrainEntity, decision), nil
}

// eventDrainScope returns the partial drain entity of the event, or nil for a drain of the full
// node. An event with a stored decision keeps the recorded scope, so a change to
// partialDrainEnabled during the drain does not change what is drained.
func (e *NodeDrainEvaluator) eventDrainScope(healthEvent model.HealthEventWithStatus) (*protos.Entity, error) {
	if recorded := healthEvent.HealthEventStatus.GetDrainDecision(); recorded != nil {
		return recorded.GetScope(), nil
	}

	return drain.PartialDrainEntity(healthEvent.HealthEvent, e.config.PartialDrainEnabled,
		e.config.PartialRemediationEntityTypes)
}

// selectDatabaseDrainMethod is selectDrainMethod for database mode. An event with no record first takes
// the method of its quarantine session, so a label change between two events does not change the method.
// The copied method passes the same guard as a recorded one, as EvaluateFault does in Kubernetes mode:
// the configuration can have changed since the earlier event chose it.
//
// The session is read for every new decision, also without a method rule set. A method rule set that
// chose the method of an earlier event can have left the configuration, and customDrain.nodeSelector
// reads labels that can change between two events.
func (e *NodeDrainEvaluator) selectDatabaseDrainMethod(ctx context.Context, healthEvent model.HealthEventWithStatus,
	partialDrainEntity *protos.Entity, healthEventStore datastore.HealthEventStore,
) (*protos.DrainDecision, bool, *DrainActionResult, error) {
	nodeName := healthEvent.HealthEvent.NodeName

	if healthEvent.HealthEventStatus.GetDrainDecision() == nil {
		decision, wait, err := e.sessionDrainMethod(ctx, healthEvent, partialDrainEntity, healthEventStore)
		if err != nil || wait != nil {
			return nil, false, wait, err
		}

		if decision != nil {
			if early := e.guardRecordedDrainMethod(ctx, nodeName, decision); early != nil {
				return nil, false, early, nil
			}

			return decision, true, nil, nil
		}
	}

	return e.selectDrainMethod(ctx, healthEvent, partialDrainEntity, e.drainMethodNode(ctx, nodeName))
}

// drainMethodNode returns the node that selectDrainMethod reads in database mode. With a method rule
// set it is the live node, and customDrain.nodeSelector reads the same copy. Without one, the cache is
// enough for customDrain.nodeSelector. The read is lazy, so an event with a record reads nothing.
func (e *NodeDrainEvaluator) drainMethodNode(ctx context.Context, nodeName string) *passNode {
	if e.hasMethodRules() {
		return e.livePassNode(ctx, nodeName)
	}

	return e.cachedNode(nodeName)
}

// selectDrainMethod chooses BuiltIn or Custom for this event. A new decision carries the
// partial drain entity as its scope, and no scope for a drain of the full node.
// A method already stored on the event is kept, so a label change during the drain
// cannot switch it. The bool is true when this pass chose the method and it still
// needs to be stored. The early result is a wait when the node or configured
// drain method is unavailable, or a fail-closed stop when a stored stop reaches this guard.
// node gives the node that the method rule sets and customDrain.nodeSelector read. An error means
// a method rule set could not be evaluated. Nothing is stored, and the caller retries. The method
// of the quarantine session is the caller's: Kubernetes mode reads it from its own records.
func (e *NodeDrainEvaluator) selectDrainMethod(ctx context.Context, healthEvent model.HealthEventWithStatus,
	partialDrainEntity *protos.Entity, node *passNode,
) (*protos.DrainDecision, bool, *DrainActionResult, error) {
	nodeName := healthEvent.HealthEvent.NodeName

	// Any stored decision counts, including one with no method, such as a stop (stopped: true).
	// Treating it as absent would drain an event that must not drain.
	if recorded := healthEvent.HealthEventStatus.GetDrainDecision(); recorded != nil {
		if early := e.guardRecordedDrainMethod(ctx, nodeName, recorded); early != nil {
			return nil, false, early, nil
		}

		return recorded, false, nil, nil
	}

	decision, retry, err := e.evaluateMethodRules(ctx, healthEvent, partialDrainEntity, node)
	if err != nil || retry != nil || decision != nil {
		return decision, decision != nil, retry, err
	}

	useCustomDrain, retry := e.shouldUseCustomDrain(ctx, nodeName, node)
	if retry != nil {
		return nil, false, retry, nil
	}

	decision = &protos.DrainDecision{Method: model.DrainMethodBuiltIn, Scope: partialDrainEntity}
	if useCustomDrain {
		decision.Method = model.DrainMethodCustom
		if e.customDrainNodes.IsScoped() {
			decision.RuleSet = model.CustomDrainNodeSelectorRuleSet
		}
	}

	return decision, true, nil, nil
}

// sessionDrainMethod returns the method of the oldest other event in the quarantine session
// that recorded one. A stopped event and a scope-only record have no method, so they do not count.
// No session, or no such event, returns no decision. A lookup that fails returns an error that
// wraps ErrQuarantineSessionLookup, so the caller does not pick a new method that could differ
// from the event it could not read.
//
// fault-quarantine can store two events of one batch a few milliseconds apart in the other order,
// so an AlreadyQuarantined event can be stored just before the event that opened the session.
// Find leaves it out of the session. Until that first event has settled, such an event waits, so
// it takes the method of the first event and does not select its own.
func (e *NodeDrainEvaluator) sessionDrainMethod(ctx context.Context, healthEvent model.HealthEventWithStatus,
	partialDrainEntity *protos.Entity, healthEventStore datastore.HealthEventStore,
) (*protos.DrainDecision, *DrainActionResult, error) {
	nodeName := healthEvent.HealthEvent.NodeName

	session, err := quarantinesession.Find(ctx, healthEventStore, nodeName)
	if err != nil {
		slog.ErrorContext(ctx, "Failed to find the quarantine session, retrying",
			"node", nodeName,
			"error", err)

		return nil, nil, fmt.Errorf("%w: %w", ErrQuarantineSessionLookup, err)
	}

	if session == nil {
		return nil, nil, nil
	}

	currentID := healthEvent.HealthEvent.GetId()

	method, ruleSet, reusedFrom, err := sessionMethodSource(session.Events, currentID)
	if err != nil {
		slog.ErrorContext(ctx, "Failed to read the drain method of the quarantine session, retrying",
			"node", nodeName,
			"error", err)

		return nil, nil, fmt.Errorf("%w: read the drain method of the quarantine session for node %s: %w",
			ErrQuarantineSessionLookup, nodeName, err)
	}

	if method == "" {
		return nil, waitForSessionStart(ctx, nodeName, session.Events, currentID), nil
	}

	slog.InfoContext(ctx, "Using the drain method of the quarantine session",
		"node", nodeName,
		"method", method,
		"ruleSet", ruleSet,
		"reusedFrom", reusedFrom)

	return &protos.DrainDecision{
		Method:     method,
		RuleSet:    ruleSet,
		ReusedFrom: reusedFrom,
		Scope:      partialDrainEntity,
	}, nil, nil
}

// sessionMethodSource returns the method of the oldest session event, other than currentID, that
// recorded one. Find returns the session oldest first, so the first event with a method is the
// one that selected it. A later event only copied that method. Two events stored at the same
// time keep the store's order, and the first of them wins. An event that has a method and no
// record id is an error: skipping it could hide the method the session already selected.
// If that event also copied its method, the returned id is the event it copied from, so that
// reusedFrom always names the event that selected the method.
func sessionMethodSource(events []datastore.HealthEventWithStatus, currentID string) (string, string, string, error) {
	for i := range events {
		decision := events[i].HealthEventStatus.DrainDecision
		if decision == nil || decision.Method == "" {
			continue
		}

		id, err := utils.ExtractDocumentID(events[i].RawEvent)
		if err != nil || id == "" {
			return "", "", "", fmt.Errorf("quarantine session event has drain method %q and no record id",
				decision.Method)
		}

		if id == currentID {
			continue
		}

		if decision.ReusedFrom != "" {
			id = decision.ReusedFrom
		}

		return decision.Method, decision.RuleSet, id, nil
	}

	return "", "", "", nil
}

// waitForSessionStart returns a wait when the current event is not in the session and the first
// event of the session has not settled. The first event settles when it stores a decision, or when
// its drain status is final with no decision, as for drainOverrides.skip. The current event then
// selects its own method. A stop of the first event comes from a Node rule, and the current event
// evaluates the same node before it reaches this check, so it stops as well. An event with no id
// cannot be found in the session, so it does not wait.
func waitForSessionStart(ctx context.Context, nodeName string, events []datastore.HealthEventWithStatus,
	currentID string) *DrainActionResult {
	if len(events) == 0 || currentID == "" || sessionContains(events, currentID) || sessionEventSettled(events[0]) {
		return nil
	}

	slog.InfoContext(ctx, "Event was stored before the first event of the quarantine session, "+
		"waiting for that event to select the drain method",
		"node", nodeName,
		"eventID", currentID)

	return &DrainActionResult{Action: ActionWait, WaitDelay: time.Minute}
}

// sessionContains reports whether an event of the session has the record id.
func sessionContains(events []datastore.HealthEventWithStatus, id string) bool {
	for i := range events {
		if eventID, err := utils.ExtractDocumentID(events[i].RawEvent); err == nil && eventID == id {
			return true
		}
	}

	return false
}

// sessionEventSettled reports whether node-drainer has finished deciding for the event. node-drainer
// sets InProgress when it enqueues the event, before it decides, so InProgress alone does not settle it.
func sessionEventSettled(event datastore.HealthEventWithStatus) bool {
	if event.HealthEventStatus.DrainDecision != nil {
		return true
	}

	switch event.HealthEventStatus.UserPodsEvictionStatus.Status {
	case datastore.StatusSucceeded, datastore.StatusFailed, datastore.AlreadyDrained,
		datastore.Stopped, datastore.Status(model.Cancelled):
		return true
	case datastore.StatusNotStarted, datastore.StatusInProgress, datastore.UnQuarantined, datastore.Quarantined,
		datastore.AlreadyQuarantined:
		return false
	default:
		return false
	}
}

// evaluateMethodRules returns the method of the first matching method rule set. No rule set, or
// no match, returns no decision, and the caller uses customDrain. Both callers pass the live node:
// a decision is stored once, so a label the cache has not caught up with would select the wrong
// method for the rest of the drain. A node that cannot be read waits and is not a rule error.
// A rule that cannot be evaluated returns an error and stores nothing.
func (e *NodeDrainEvaluator) evaluateMethodRules(ctx context.Context, healthEvent model.HealthEventWithStatus,
	partialDrainEntity *protos.Entity, snapshot *passNode) (*protos.DrainDecision, *DrainActionResult, error) {
	if !e.hasMethodRules() {
		return nil, nil, nil
	}

	nodeName := healthEvent.HealthEvent.NodeName

	node, err := snapshot.get()
	if err != nil {
		slog.ErrorContext(ctx, "Failed to get node to evaluate method rule sets, retrying",
			"node", nodeName,
			"error", err)

		return nil, &DrainActionResult{Action: ActionWait, WaitDelay: time.Minute}, nil
	}

	winner, matched, evalErr := e.methodRules.Evaluate(ruleset.Input{
		Event: healthEvent.HealthEvent,
		Node:  node,
	})
	ruleset.Observe(metrics.RuleSets, winner, matched, evalErr)

	if evalErr != nil {
		slog.ErrorContext(ctx, "Method rule set evaluation failed",
			"node", nodeName,
			"error", evalErr)

		return nil, nil, fmt.Errorf("evaluate method rule sets for node %s: %w", nodeName, evalErr)
	}

	if !matched {
		return nil, nil, nil
	}

	slog.InfoContext(ctx, "Method rule set matched",
		"node", nodeName,
		"ruleSet", winner.Common().Name,
		"method", winner.Drain.Method)

	return &protos.DrainDecision{
		RuleSet: winner.Common().Name,
		Method:  winner.Drain.Method,
		Scope:   partialDrainEntity,
	}, nil, nil
}

// hasMethodRules reports whether an enabled rule set selects a drain method.
func (e *NodeDrainEvaluator) hasMethodRules() bool {
	return e.methodRules != nil && len(e.methodRules.Names()) > 0
}

// guardRecordedDrainMethod stops a pass that would drain against a stored method
// the current configuration cannot perform. It does not choose a different method.
func (e *NodeDrainEvaluator) guardRecordedDrainMethod(ctx context.Context, nodeName string,
	recorded *protos.DrainDecision) *DrainActionResult {
	// restoreStop handles this before selectDrainMethod. Keep this defensive check
	// fail-closed if another caller reaches this helper with a recorded stop.
	if recorded.GetStopped() {
		slog.InfoContext(ctx, "Recorded stop is kept, drain will not run",
			"node", nodeName,
			"ruleSet", recorded.GetRuleSet())

		return stopResult(recorded.GetScope(), recorded)
	}

	switch recorded.GetMethod() {
	case model.DrainMethodCustom:
		if e.config.CustomDrain.Enabled && e.customDrainClient != nil {
			return nil
		}

		e.countRecordedDrainGuard(ctx, nodeName, recorded, metrics.ErrorTypeRecordedCustomDrainUnavailable,
			"Recorded custom drain cannot run because custom drain is unavailable")
	case model.DrainMethodBuiltIn:
		// A rule set that left the configuration does not change the method. BuiltIn then uses
		// the top-level lists. The warning is counted on every pass, as the other guards are.
		e.warnMissingRecordedRuleSet(ctx, nodeName, recorded)

		// With custom drain off, empty lists act as they do for an event with no record.
		// With custom drain on and unscoped, validation requires empty lists, so the drain
		// would complete without evicting any pod.
		if !e.config.CustomDrain.Enabled || len(e.config.UserNamespaces) > 0 || len(e.config.PodDrainPolicies) > 0 {
			return nil
		}

		e.countRecordedDrainGuard(ctx, nodeName, recorded, metrics.ErrorTypeRecordedBuiltInNoPodPolicies,
			"Recorded built-in drain has no userNamespaces and no podDrainPolicies")
	default:
		e.countRecordedDrainGuard(ctx, nodeName, recorded, metrics.ErrorTypeRecordedDrainMethodUnknown,
			"Recorded drain method is not supported")
	}

	return &DrainActionResult{Action: ActionWait, WaitDelay: time.Minute}
}

// warnMissingRecordedRuleSet counts a BuiltIn decision whose rule set is no longer configured.
// An empty rule set is the default, and a name that is still configured, including a disabled
// rule set, is kept. The drain continues with the top-level lists.
func (e *NodeDrainEvaluator) warnMissingRecordedRuleSet(ctx context.Context, nodeName string,
	recorded *protos.DrainDecision) {
	ruleSet := recorded.GetRuleSet()
	if ruleSet == "" {
		return
	}

	if _, known := e.knownRuleSets[ruleSet]; known {
		return
	}

	slog.WarnContext(ctx, "Recorded drain rule set is no longer in the configuration, keeping the built-in method",
		"node", nodeName,
		"ruleSet", ruleSet,
		"method", recorded.GetMethod())
	metrics.ProcessingErrors.WithLabelValues(metrics.ErrorTypeRecordedRuleSetMissing, nodeName).Inc()
}

// countRecordedDrainGuard logs and counts a stored decision that the current configuration
// cannot carry out, under the given processing error type.
func (e *NodeDrainEvaluator) countRecordedDrainGuard(ctx context.Context, nodeName string,
	recorded *protos.DrainDecision, errorType, message string) {
	slog.ErrorContext(ctx, message,
		"node", nodeName,
		"method", recorded.GetMethod(),
		"stopped", recorded.GetStopped())

	metrics.ProcessingErrors.WithLabelValues(errorType, nodeName).Inc()
}

// stopResult is the result for an event that a stop rule set matched. It does not drain.
func stopResult(scope *protos.Entity, decision *protos.DrainDecision) *DrainActionResult {
	return &DrainActionResult{
		Action:             ActionStop,
		Status:             model.Stopped,
		PartialDrainEntity: scope,
		DrainDecision:      decision,
	}
}

// recordAndEvaluateNewDecision stores a new decision, then returns the drain action for it.
// The built-in checks can force-delete pods past their deadline, so they run only after the store.
// The custom drain checks only read; they run first so that an event whose node the CR of another
// event has already drained is marked AlreadyDrained and records only its scope. The completed CR of
// this event still gets the Custom decision. That CR has no record when its drain started before
// node-drainer recorded decisions.
func (e *NodeDrainEvaluator) recordAndEvaluateNewDecision(ctx context.Context, decision *protos.DrainDecision,
	healthEvent model.HealthEventWithStatus, partialDrainEntity *protos.Entity,
	recordDecision RecordDrainDecisionFunc) (*DrainActionResult, error) {
	nodeName := healthEvent.HealthEvent.NodeName

	if decision.GetMethod() != model.DrainMethodCustom {
		if err := storeDrainDecision(ctx, recordDecision, decision, nodeName); err != nil {
			return nil, err
		}

		return e.evaluateRecordedDrainMethod(ctx, decision, healthEvent, partialDrainEntity)
	}

	action, err := e.evaluateCustomDrain(ctx, healthEvent, partialDrainEntity)
	if err != nil || action == nil || action.Action == ActionCancel {
		return action, err
	}

	if action.drainedByOtherCR {
		action.DrainDecision = &protos.DrainDecision{Scope: partialDrainEntity}

		return action, nil
	}

	if err := storeDrainDecision(ctx, recordDecision, decision, nodeName); err != nil {
		return nil, err
	}

	action.DrainDecision = decision

	return action, nil
}

// storeDrainDecision calls the recorder and wraps any failure in ErrDrainDecisionNotRecorded.
// A missing recorder is a failure, so a new decision is never acted on unstored.
// A stored decision that copies the session method counts as a reuse.
func storeDrainDecision(ctx context.Context, recordDecision RecordDrainDecisionFunc,
	decision *protos.DrainDecision, nodeName string) error {
	if recordDecision == nil {
		return fmt.Errorf("%w: node %s has no drain decision recorder", ErrDrainDecisionNotRecorded, nodeName)
	}

	if err := recordDecision(ctx, decision); err != nil {
		return fmt.Errorf("%w: %w", ErrDrainDecisionNotRecorded, err)
	}

	if decision.GetReusedFrom() != "" {
		metrics.SessionMethodReused.WithLabelValues(decision.GetMethod()).Inc()
	}

	return nil
}

// evaluateRecordedDrainMethod selects the next drain action for the stored method.
func (e *NodeDrainEvaluator) evaluateRecordedDrainMethod(ctx context.Context, decision *protos.DrainDecision,
	healthEvent model.HealthEventWithStatus, partialDrainEntity *protos.Entity) (*DrainActionResult, error) {
	var (
		action *DrainActionResult
		err    error
	)

	if decision.GetMethod() == model.DrainMethodCustom {
		action, err = e.evaluateCustomDrain(ctx, healthEvent, partialDrainEntity)
	} else {
		action, err = e.evaluateUserNamespaceActions(ctx, healthEvent, partialDrainEntity)
	}

	if action != nil {
		action.DrainDecision = decision
	}

	return action, err
}

// shouldUseCustomDrain reports whether the node is drained by the custom drain plugin
// rather than the built-in eviction path. When customDrain.nodeSelector is set the answer
// depends on the labels of the node that snapshot reads, and a node that cannot be read yields
// a retry result instead of a decision: guessing either path would drain the node the wrong way.
func (e *NodeDrainEvaluator) shouldUseCustomDrain(ctx context.Context, nodeName string,
	snapshot *passNode) (bool, *DrainActionResult) {
	if !e.config.CustomDrain.Enabled || e.customDrainClient == nil {
		return false, nil
	}

	if !e.customDrainNodes.IsScoped() {
		return true, nil
	}

	node, err := snapshot.get()
	if err != nil {
		slog.ErrorContext(ctx, "Failed to get node to evaluate customDrain.nodeSelector, retrying",
			"node", nodeName,
			"error", err)

		return false, &DrainActionResult{Action: ActionWait, WaitDelay: time.Minute}
	}

	matches := e.customDrainNodes.Matches(node)

	slog.InfoContext(ctx, "Selected drain path for node",
		"node", nodeName,
		"customDrain", matches)

	return matches, nil
}

// nodeDeletedLookupTimeout bounds the API server read of a node missing from the cache. It is well
// under the queue's requeue backoff (queue.DefaultRequeueBackoffBase), so a server that does not
// answer delays the event once, and the event keeps its usual path.
var nodeDeletedLookupTimeout = 5 * time.Second

// nodeDeleted reports whether the event's node was deleted. Every step after this one needs the
// node: the already-drained check reads it, a DrainRequest waits for a plugin that cannot drain a
// missing node, and the state label write fails. Each would retry the event forever. A node
// missing from the informer cache is checked with the API server, so one the cache has not caught
// up with is not taken for deleted, and a failed check keeps the event on its usual path.
func (e *NodeDrainEvaluator) nodeDeleted(ctx context.Context, nodeName string) bool {
	if _, err := e.informers.GetNode(nodeName); err == nil || !apierrors.IsNotFound(err) {
		return false
	}

	lookupCtx, cancel := context.WithTimeout(ctx, nodeDeletedLookupTimeout)
	defer cancel()

	deleted, err := e.informers.NodeDeleted(lookupCtx, nodeName)
	if err != nil {
		slog.WarnContext(ctx, "Failed to check whether the node was deleted",
			"node", nodeName,
			"error", err)

		return false
	}

	return deleted
}

// deletedNodeResult cancels the event of a deleted node. Its pods went with it, so there is
// nothing left to drain.
func deletedNodeResult(ctx context.Context, nodeName string) *DrainActionResult {
	slog.InfoContext(ctx, "Cancelling event for a node that no longer exists", "node", nodeName)

	return &DrainActionResult{
		Action:      ActionCancel,
		Status:      model.Cancelled,
		NodeDeleted: true,
	}
}

func (e *NodeDrainEvaluator) handleAlreadyQuarantined(ctx context.Context, statusStr string,
	healthEvent model.HealthEventWithStatus, partialDrainEntity *protos.Entity,
	healthEventStore datastore.HealthEventStore) *DrainActionResult {
	if statusStr != string(model.AlreadyQuarantined) {
		return nil
	}

	nodeName := healthEvent.HealthEvent.NodeName

	isDrained, early, err := e.isNodeAlreadyDrained(ctx, healthEvent.HealthEvent.Id, partialDrainEntity,
		nodeName, healthEventStore)
	if err != nil {
		slog.ErrorContext(ctx, "Failed to check if node is already drained",
			"node", nodeName,
			"error", err)

		return &DrainActionResult{
			Action:    ActionWait,
			WaitDelay: time.Minute,
		}
	}

	if isDrained {
		return coveredDrainResult(healthEvent, partialDrainEntity)
	}

	return early
}

// coveredDrainResult marks the event AlreadyDrained and, when it has no record yet, carries the
// scope to store. A nil scope is a drain of the full node. An event that already has a record
// keeps that record.
func coveredDrainResult(healthEvent model.HealthEventWithStatus, partialDrainEntity *protos.Entity) *DrainActionResult {
	result := &DrainActionResult{
		Action: ActionMarkAlreadyDrained,
		Status: model.AlreadyDrained,
	}

	if healthEvent.HealthEventStatus.GetDrainDecision() == nil {
		result.DrainDecision = &protos.DrainDecision{Scope: partialDrainEntity}
		result.DrainSucceededFrom = coveredDrainWithoutDecisionFrom
	}

	return result
}

// evaluateUserNamespaceActions selects the next drain action using pod policies
// when configured, or the legacy namespace rules otherwise.
func (e *NodeDrainEvaluator) evaluateUserNamespaceActions(ctx context.Context,
	healthEvent model.HealthEventWithStatus, partialDrainEntity *protos.Entity) (*DrainActionResult, error) {
	if len(e.config.PodDrainPolicies) > 0 {
		return e.evaluatePodPolicyActions(ctx, healthEvent, partialDrainEntity)
	}

	nodeName := healthEvent.HealthEvent.NodeName

	systemNamespaces := e.config.SystemNamespaces
	ns := namespaces{
		immediateEvictionNamespaces:  make([]string, 0),
		allowCompletionNamespaces:    make([]string, 0),
		deleteAfterTimeoutNamespaces: make([]string, 0),
	}
	forceImmediateEviction := healthEvent.HealthEvent.DrainOverrides != nil &&
		healthEvent.HealthEvent.DrainOverrides.Force

	if forceImmediateEviction {
		slog.InfoContext(ctx, "DrainOverrides.Force is true, forcing immediate eviction for all namespaces on node",
			"node", nodeName)
	}

	for _, userNamespace := range e.config.UserNamespaces {
		matchedNamespaces, err := e.informers.GetNamespacesMatchingPattern(ctx,
			userNamespace.Name, systemNamespaces, nodeName)
		if err != nil {
			slog.ErrorContext(ctx, "Failed to get namespaces for pattern",
				"pattern", userNamespace.Name,
				"error", err)

			return &DrainActionResult{
				Action:    ActionWait,
				WaitDelay: time.Minute,
			}, nil
		}

		mapUserNamespacesToMode(ctx, &ns, forceImmediateEviction, userNamespace, matchedNamespaces)
	}

	return e.getAction(ctx, ns, nodeName, partialDrainEntity), nil
}

func mapUserNamespacesToMode(
	ctx context.Context, ns *namespaces, forceImmediateEviction bool,
	userNamespace config.UserNamespace, matchedNamespaces []string,
) {
	switch {
	case forceImmediateEviction || userNamespace.Mode == config.ModeImmediateEvict:
		ns.immediateEvictionNamespaces = append(ns.immediateEvictionNamespaces, matchedNamespaces...)
	case userNamespace.Mode == config.ModeAllowCompletion:
		ns.allowCompletionNamespaces = append(ns.allowCompletionNamespaces, matchedNamespaces...)
	case userNamespace.Mode == config.ModeDeleteAfterTimeout:
		ns.deleteAfterTimeoutNamespaces = append(ns.deleteAfterTimeoutNamespaces, matchedNamespaces...)
	default:
		slog.ErrorContext(ctx, "unsupported mode", "mode", userNamespace.Mode)
	}
}

// getAction checks Immediate, DeleteAfterTimeout, then AllowCompletion workloads,
// carrying each mode's pod filter into the returned action.
func (e *NodeDrainEvaluator) getAction(ctx context.Context, ns namespaces, nodeName string,
	partialDrainEntity *protos.Entity) *DrainActionResult {
	if len(ns.immediateEvictionNamespaces) > 0 {
		timeout := e.config.EvictionTimeoutInSeconds.Duration
		if !e.informers.CheckIfAllPodsAreEvictedInImmediateMode(ctx, ns.immediateEvictionNamespaces, nodeName,
			timeout, partialDrainEntity, ns.podFilters[config.ModeImmediateEvict]) {
			slog.InfoContext(ctx, "Performing immediate eviction for node", "node", nodeName)

			return &DrainActionResult{
				Action:             ActionEvictImmediate,
				Namespaces:         ns.immediateEvictionNamespaces,
				Timeout:            timeout,
				PartialDrainEntity: partialDrainEntity,
				PodFilter:          ns.podFilters[config.ModeImmediateEvict],
			}
		}
	}

	// Priority 2: DeleteAfterTimeout - pods have a deadline and must be force-deleted after timeout
	// Process BEFORE AllowCompletion to ensure timeout-based eviction is not blocked
	if len(ns.deleteAfterTimeoutNamespaces) > 0 {
		action := e.handleDeleteAfterTimeoutNamespaces(ctx, ns, nodeName, partialDrainEntity)
		if action != nil {
			return action
		}
	}

	// Priority 3: AllowCompletion - pods wait indefinitely for natural completion
	// Checked last since they have no deadline (unlike DeleteAfterTimeout)
	if len(ns.allowCompletionNamespaces) > 0 {
		action := e.handleAllowCompletionNamespaces(ctx, ns, nodeName, partialDrainEntity)
		if action != nil {
			return action
		}
	}

	slog.InfoContext(ctx, "All pods evicted successfully on node", "node", nodeName)

	return &DrainActionResult{
		Action: ActionUpdateStatus,
		Status: model.StatusSucceeded,
	}
}

// handleAllowCompletionNamespaces requests a completion check while selected pods
// remain or cannot be listed, and returns nil once no selected pods remain.
func (e *NodeDrainEvaluator) handleAllowCompletionNamespaces(ctx context.Context, ns namespaces, nodeName string,
	partialDrainEntity *protos.Entity) *DrainActionResult {
	hasRemainingPods := false

	for _, namespace := range ns.allowCompletionNamespaces {
		pods, err := e.informers.FindEvictablePodsInNamespaceAndNode(ctx, namespace, nodeName, partialDrainEntity,
			ns.podFilters[config.ModeAllowCompletion])
		if err != nil {
			slog.ErrorContext(ctx, "Failed to check pods in namespace on node",
				"namespace", namespace,
				"node", nodeName,
				"error", err)

			hasRemainingPods = true

			break
		}

		if len(pods) > 0 {
			hasRemainingPods = true
			break
		}
	}

	if hasRemainingPods {
		slog.InfoContext(ctx, "Checking pod completion status for AllowCompletion namespaces on node",
			"node", nodeName)

		return &DrainActionResult{
			Action:             ActionCheckCompletion,
			Namespaces:         ns.allowCompletionNamespaces,
			PartialDrainEntity: partialDrainEntity,
			PodFilter:          ns.podFilters[config.ModeAllowCompletion],
		}
	}

	return nil
}

// handleDeleteAfterTimeoutNamespaces requests a deadline-based drain while selected
// pods remain or cannot be listed, and returns nil once no selected pods remain.
func (e *NodeDrainEvaluator) handleDeleteAfterTimeoutNamespaces(ctx context.Context, ns namespaces, nodeName string,
	partialDrainEntity *protos.Entity) *DrainActionResult {
	hasRemainingPods := false

	for _, namespace := range ns.deleteAfterTimeoutNamespaces {
		pods, err := e.informers.FindEvictablePodsInNamespaceAndNode(ctx, namespace, nodeName, partialDrainEntity,
			ns.podFilters[config.ModeDeleteAfterTimeout])
		if err != nil {
			slog.ErrorContext(ctx, "Failed to check pods in namespace on node",
				"namespace", namespace,
				"node", nodeName,
				"error", err)

			hasRemainingPods = true

			break
		}

		if len(pods) > 0 {
			hasRemainingPods = true
			break
		}
	}

	if hasRemainingPods {
		slog.InfoContext(ctx, "Deleting pods after timeout for DeleteAfterTimeout namespaces on node",
			"node", nodeName)

		return &DrainActionResult{
			Action:             ActionEvictWithTimeout,
			Namespaces:         ns.deleteAfterTimeoutNamespaces,
			Timeout:            time.Duration(e.config.DeleteAfterTimeoutMinutes) * time.Minute,
			PartialDrainEntity: partialDrainEntity,
			PodFilter:          ns.podFilters[config.ModeDeleteAfterTimeout],
		}
	}

	return nil
}

func isTerminalStatus(status model.Status) bool {
	return status == model.StatusSucceeded ||
		status == model.StatusFailed ||
		status == model.Cancelled ||
		status == model.AlreadyDrained ||
		status == model.Stopped
}

func (e *NodeDrainEvaluator) evaluateCustomDrain(ctx context.Context, healthEvent model.HealthEventWithStatus,
	partialDrainEntity *protos.Entity) (*DrainActionResult, error) {
	nodeName := healthEvent.HealthEvent.NodeName
	// HealthEvent.Id holds the record ID here. ProcessEventGeneric sets it.
	eventID := healthEvent.HealthEvent.Id

	if eventID == "" {
		return nil, fmt.Errorf("health event for node %s is missing Id, cannot generate DrainRequest CR name", nodeName)
	}

	crName := customdrain.GenerateCRName(nodeName, eventID)

	drainInProgress, completedCRs, err := e.customDrainClient.DrainsForNode(ctx, nodeName)
	if err != nil {
		slog.ErrorContext(ctx, "Failed to check if any drain CR exists for node",
			"node", nodeName,
			"error", err)

		return &DrainActionResult{
			Action:    ActionWait,
			WaitDelay: customDrainPollInterval,
		}, nil
	}

	crExists, isComplete, err := e.customDrainClient.GetCRStatus(ctx, crName)
	if err != nil {
		slog.ErrorContext(ctx, "Failed to get drain CR status",
			"node", nodeName,
			"crName", crName,
			"error", err)

		span := tracing.SpanFromContext(ctx)
		span.SetAttributes(
			attribute.String("node_drainer.custom_cr.name", crName),
			attribute.String("node_drainer.custom_cr.status", "error"),
		)

		return &DrainActionResult{
			Action:    ActionWait,
			WaitDelay: customDrainPollInterval,
		}, nil
	}

	if !crExists {
		return e.evaluateOtherCustomDrains(ctx, healthEvent.HealthEvent, crName, partialDrainEntity, drainInProgress,
			completedCRs)
	}

	span := tracing.SpanFromContext(ctx)
	if !isComplete {
		slog.DebugContext(ctx, "Drain CR in progress",
			"node", nodeName,
			"crName", crName)

		span.SetAttributes(
			attribute.String("node_drainer.custom_cr.name", crName),
		)

		return &DrainActionResult{
			Action:    ActionWait,
			WaitDelay: customDrainPollInterval,
		}, nil
	}

	slog.InfoContext(ctx, "Drain CR completed",
		"node", nodeName,
		"crName", crName)

	span.SetAttributes(
		attribute.String("node_drainer.custom_cr.name", crName),
		attribute.String("node_drainer.custom_cr.status", "completed"),
	)

	return &DrainActionResult{
		Action:             ActionMarkAlreadyDrained,
		Status:             model.AlreadyDrained,
		DrainSucceededFrom: customDrainCompletedFrom,
	}, nil
}

// An event without its own CR waits for a running drain. Only a completed CR of the live quarantine
// can cover it, and only an event still in that quarantine can start a drain.
func (e *NodeDrainEvaluator) evaluateOtherCustomDrains(ctx context.Context, event *protos.HealthEvent, crName string,
	partialDrainEntity *protos.Entity, drainInProgress bool, completedCRs []string) (*DrainActionResult, error) {
	nodeName := event.NodeName

	if drainInProgress {
		slog.InfoContext(ctx, "Another drain CR is in progress for this node, waiting",
			"node", nodeName)

		return &DrainActionResult{
			Action:    ActionWait,
			WaitDelay: customDrainPollInterval,
		}, nil
	}

	events, _, err := e.liveQuarantineEvents(ctx, nodeName)
	if err != nil {
		slog.ErrorContext(ctx, "Failed to check the quarantine before a custom drain",
			"node", nodeName,
			"error", err)

		return &DrainActionResult{
			Action:    ActionWait,
			WaitDelay: customDrainPollInterval,
		}, nil
	}

	var active, covered bool

	for _, listed := range events {
		active = active || listed.GetId() == event.GetId() || repeatsListedFault(event, listed)
		covered = covered || slices.Contains(completedCRs, customdrain.GenerateCRName(nodeName, listed.GetId()))
	}

	if !covered {
		if !active {
			return staleQuarantineResult(), nil
		}

		return e.createCRResult(ctx, nodeName, crName, partialDrainEntity)
	}

	slog.InfoContext(ctx, "Another drain CR completed for this node, marking as already drained",
		"node", nodeName)

	return &DrainActionResult{
		Action:             ActionMarkAlreadyDrained,
		Status:             model.AlreadyDrained,
		DrainSucceededFrom: customDrainCompletedFrom,
		drainedByOtherCR:   true,
	}, nil
}

// repeatsListedFault reports whether the event reports the fault of a listed event again. fault-quarantine lists only
// the first report of a fault. A report that is older than the listed one is from an earlier quarantine.
// fault-remediation applies the same rule before it acts on the event (activeQuarantineContainsEvent).
func repeatsListedFault(event, listed *protos.HealthEvent) bool {
	if event.GetGeneratedTimestamp().AsTime().Before(listed.GetGeneratedTimestamp().AsTime()) {
		return false
	}

	fault := annotation.NewHealthEventsAnnotationMap()
	fault.AddOrUpdateEvent(listed)

	_, repeats := fault.GetEvent(event)

	return repeats
}

// The informer can still show the previous quarantine when the datastore delivers a new fault.
func (e *NodeDrainEvaluator) liveQuarantineEvents(ctx context.Context,
	nodeName string) ([]*protos.HealthEvent, bool, error) {
	node, err := e.liveNode(ctx, nodeName)
	if err != nil {
		return nil, false, err
	}

	return e.quarantineEvents(ctx, node)
}

// createCRResult is the result that creates the drain CR of the event.
func (e *NodeDrainEvaluator) createCRResult(ctx context.Context, nodeName, crName string,
	partialDrainEntity *protos.Entity) (*DrainActionResult, error) {
	namespaces, err := e.informers.GetNamespacesMatchingPattern(ctx, "*", e.config.SystemNamespaces, nodeName)
	if err != nil {
		return nil, fmt.Errorf("failed to get user namespaces: %w", err)
	}

	slog.InfoContext(ctx, "Creating custom drain CR",
		"node", nodeName,
		"crName", crName)

	return &DrainActionResult{
		Action:             ActionCreateCR,
		Namespaces:         namespaces,
		PartialDrainEntity: partialDrainEntity,
	}, nil
}

/*
This function determines whether we can skip draining for the current unhealthy HealthEvent. A full drain can be
skipped if a previous full drain completed against the node after it was most-recently quarantined. Additionally,
a partial drain can be skipped if either a previous full drain or a previous partial drain against the same impacted
entity completed against the node after it was most-recently quarantined.

To discover the set of unhealthy HealthEvents which may allow a drain to be skipped, we will fetch the
quarantineHealthEvent annotation for the current node. Each HealthEvent on the annotation includes the object ID
which can be used to query the backing DB for an up-to-date full HealthEventWithStatus object which includes its
current drain status.

Partial drain example:

1. Suppose the current HealthEvent received by the node-drainer is for event 70bd4fc9ffa9f5eca91c340c which has
recommended action COMPONENT_RESET and impacted entity GPU_UUID GPU-123.

2. Next, we fetch the quarantineHealthEvent annotation for the current node, and it has the following 2 events:

	   [{
	    id: '68bd4fc9ffa9f5eca91c340c',
		version: 1,
		agent: 'syslog-health-monitor',
		componentclass: 'GPU',
		checkname: 'SysLogsXIDError',
		isfatal: true,
		ishealthy: false,
		recommendedaction: 2,
		entitiesimpacted: [
		  {
			entitytype: 'GPU_UUID',
			entityvalue: 'GPU-123'
		  }
		],
		nodename: 'node-123'
	  },
	  {
	    id: '70bd4fc9ffa9f5eca91c340c',
		version: 1,
		agent: 'syslog-health-monitor',
		componentclass: 'GPU',
		checkname: 'SysLogsXIDError',
		isfatal: true,
		ishealthy: false,
		recommendedaction: 2,
		entitiesimpacted: [
		  {
			entitytype: 'GPU_UUID',
			entityvalue: 'GPU-123'
		  }
		],
		nodename: 'node-123'
	  }]

3. The second HealthEvent with ID 70bd4fc9ffa9f5eca91c340c matches the ID for our current event so we will ignore that
event. The first event has ID 68bd4fc9ffa9f5eca91c340c and corresponds to a different event so we will query our
backing database with this ID. Suppose the full HealthEventWithStatus item includes this status section:

		healtheventstatus: {
		  nodequarantined: 'Quarantined',
		  userpodsevictionstatus: {
		    status: 'Succeeded'
		  },
		  faultremediated: null
	    }

4. Since this previous drain completed and was a partial drain which matches the same GPU-123 impacted entity, we will
skip draining for the current event 70bd4fc9ffa9f5eca91c340c and update its status section to:

		healtheventstatus: {
		  nodequarantined: 'Quarantined',
		  userpodsevictionstatus: {
		    status: 'AlreadyDrained'
		  },
		  faultremediated: null
	    }
*/
func (e *NodeDrainEvaluator) isNodeAlreadyDrained(ctx context.Context, currentEventId string,
	currentPartialDrainEntity *protos.Entity, nodeName string,
	healthEventStore datastore.HealthEventStore) (bool, *DrainActionResult, error) {
	node, err := e.informers.GetNode(nodeName)
	if err != nil {
		return false, nil, fmt.Errorf("failed to get node %s: %w", nodeName, err)
	}

	cached, hasQuarantine, err := e.quarantineEvents(ctx, node)
	if err != nil {
		return false, nil, err
	}

	// cancelStaleQuarantine found the annotation, so a cache without it is behind the API server.
	if !hasQuarantine {
		return false, &DrainActionResult{Action: ActionWait, WaitDelay: time.Minute}, nil
	}

	// With no other event to check, a running drain need not wait for the API server.
	if !slices.ContainsFunc(cached, func(event *protos.HealthEvent) bool { return event.GetId() != currentEventId }) {
		return false, nil, nil
	}

	events, hasQuarantine, err := e.liveQuarantineEvents(ctx, nodeName)
	if err != nil {
		return false, nil, err
	}

	if !hasQuarantine {
		return false, staleQuarantineResult(), nil
	}

	alreadyDrained, err := drain.IsNodeDrained(ctx, healthEventStore, nodeName, events, currentEventId,
		currentPartialDrainEntity, e.config.PartialDrainEnabled)
	if errors.Is(err, drain.ErrHealthEventNotFound) {
		// The earlier events that are gone cannot show a drain, so the current event drains the node.
		slog.WarnContext(ctx, "Earlier health event of the quarantine is no longer in the datastore, draining for "+
			"the current event", "node", nodeName, "error", err)

		return false, nil, nil
	}

	return alreadyDrained, nil, err
}

// quarantineEvents returns the events in the quarantineHealthEvent annotation of the node. An event that an old
// fault-quarantine wrote can have no ID. The second result is false when the node has no annotation.
func (e *NodeDrainEvaluator) quarantineEvents(ctx context.Context,
	node *v1.Node) ([]*protos.HealthEvent, bool, error) {
	quarantineHealthEventAnnotationStr, ok := node.Annotations[common.QuarantineHealthEventAnnotationKey]
	if !ok {
		slog.InfoContext(ctx, "No quarantine annotation found for node", "node", node.Name)

		return nil, false, nil
	}

	healthEventsMap := annotation.NewHealthEventsAnnotationMap()

	err := healthEventsMap.UnmarshalJSON([]byte(quarantineHealthEventAnnotationStr))
	if err != nil {
		// As in fault-quarantine, also accept the old format, a single event.
		var single protos.HealthEvent
		if json.Unmarshal([]byte(quarantineHealthEventAnnotationStr), &single) != nil {
			return nil, true, fmt.Errorf("failed to unmarshal quarantine annotation for node %s: %w", node.Name, err)
		}

		healthEventsMap.AddOrUpdateEvent(&single)
	}

	slog.InfoContext(ctx, "HealthEvents which are part of quarantineHealthEvent annotation",
		"eventCount", len(healthEventsMap.Events))

	events := make([]*protos.HealthEvent, 0, len(healthEventsMap.Events))
	for _, healthEventFromAnnotation := range healthEventsMap.Events {
		if len(healthEventFromAnnotation.Id) == 0 {
			slog.ErrorContext(ctx, "HealthEvent is missing ID for database lookup, expected for old events",
				"message", healthEventFromAnnotation.Message)
		}

		events = append(events, healthEventFromAnnotation)
	}

	return events, true, nil
}

// ScopeForEvent reports the drain scope for a metric label. A recorded decision wins, so a change
// to partialDrainEnabled does not relabel a drain that already happened. A nil decision is derived.
func ScopeForEvent(decision *protos.DrainDecision, healthEvent *protos.HealthEvent,
	partialDrainEnabled bool, entityTypes model.PartialRemediationEntityTypes) (DrainScope, *protos.Entity) {
	if decision != nil {
		if scope := decision.GetScope(); scope != nil {
			return DrainScopePartial, scope
		}

		return DrainScopeFull, nil
	}

	return DrainScopeFor(healthEvent, partialDrainEnabled, entityTypes)
}

// DrainScopeFor reports whether the event drains the whole node or a single entity, and the
// entity when the drain is partial. Callers need both, so returning them together keeps the
// scope label and the entity from being derived independently and drifting apart.
func DrainScopeFor(healthEvent *protos.HealthEvent, partialDrainEnabled bool,
	entityTypes model.PartialRemediationEntityTypes) (DrainScope, *protos.Entity) {
	entity, err := drain.PartialDrainEntity(healthEvent, partialDrainEnabled, entityTypes)
	if err != nil || entity == nil {
		return DrainScopeFull, nil
	}

	return DrainScopePartial, entity
}
