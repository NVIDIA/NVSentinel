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

package reconciler

import (
	"context"
	"fmt"
	"log/slog"

	"go.opentelemetry.io/otel/attribute"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	ctrl "sigs.k8s.io/controller-runtime"

	"github.com/nvidia/nvsentinel/commons/pkg/ruleset"
	"github.com/nvidia/nvsentinel/commons/pkg/statemanager"
	"github.com/nvidia/nvsentinel/commons/pkg/tracing"
	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/config"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/events"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/metrics"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
)

// tryStopRemediation returns (result, err, true) when a stop rule set decides the event: a stop
// recorded on an earlier pass, or a stop that the rule sets select now. A rule set that cannot be
// evaluated also returns true with the error, so the event is retried with backoff and nothing
// changes. Otherwise it returns (zero, nil, false), and the event goes on to the checks that read
// its action. A rule set that selects an action sets the action of the event first.
func (r *FaultRemediationReconciler) tryStopRemediation(
	ctx context.Context,
	healthEventWithStatus *events.HealthEventDoc,
	eventWithToken datastore.EventWithToken,
	watcherInstance datastore.ChangeStreamWatcher,
	healthEventStore datastore.HealthEventStore,
) (ctrl.Result, error, bool) {
	decision, err := r.evaluateOrRestoreDecision(ctx, healthEventWithStatus, eventWithToken, healthEventStore)
	if err != nil {
		return ctrl.Result{}, err, true
	}

	if !decision.GetStopped() {
		return ctrl.Result{}, nil, false
	}

	res, err := r.executeStop(ctx, healthEventWithStatus, decision, eventWithToken, watcherInstance,
		healthEventStore)

	return res, err, true
}

// evaluateOrRestoreDecision returns the rule set decision of the event, or nil when no rule set
// decides it. A recorded decision is kept: a recorded stop is restored, a recorded action stays
// the action of the event, and a rule set that matches later does not replace either.
// Only an event with no recorded decision evaluates the rule sets.
func (r *FaultRemediationReconciler) evaluateOrRestoreDecision(
	ctx context.Context,
	healthEventWithStatus *events.HealthEventDoc,
	eventWithToken datastore.EventWithToken,
	healthEventStore datastore.HealthEventStore,
) (*protos.RemediationDecision, error) {
	recorded := healthEventWithStatus.HealthEventStatus.GetRemediationDecision()
	if recorded.GetStopped() {
		return recorded, nil
	}

	if recorded != nil {
		// ActionName reads the recorded action. The rule set name keeps an escalation ladder from replacing it.
		healthEventWithStatus.RuleSet = recorded.GetRuleSet()

		return nil, nil
	}

	return r.evaluateRuleSets(ctx, healthEventWithStatus, eventWithToken, healthEventStore)
}

// evaluateRuleSets runs the rule sets for an event with no recorded decision. With no rule sets
// there is nothing to decide, and the node is not read. A rule set that cannot be evaluated
// returns an error, so the event is retried and nothing is recorded.
//
// A stop is recorded before anything acts on it, so a retry restores the stop and does not
// evaluate the rule sets again. An action is set on the event and returned. recordRemediationDecision
// records it with the rest of the decision, before the log collector and the CR.
func (r *FaultRemediationReconciler) evaluateRuleSets(
	ctx context.Context,
	healthEventWithStatus *events.HealthEventDoc,
	eventWithToken datastore.EventWithToken,
	healthEventStore datastore.HealthEventStore,
) (*protos.RemediationDecision, error) {
	if r.Config.RuleSets == nil || len(r.Config.RuleSets.Names()) == 0 {
		return nil, nil
	}

	nodeName := healthEventWithStatus.HealthEvent.NodeName

	node, err := r.readNodeForRuleSets(ctx, healthEventWithStatus)
	if err != nil || node == nil {
		return nil, err
	}

	winner, matched, evalErr := r.Config.RuleSets.Evaluate(ruleset.Input{
		Event: healthEventWithStatus.HealthEvent,
		Node:  node,
	})
	ruleset.Observe(metrics.RuleSets, winner, matched, evalErr)

	if evalErr != nil {
		recordStopError(ctx, nodeName, "rule_set_evaluation_error", evalErr)

		return nil, fmt.Errorf("evaluate rule sets for node %s: %w", nodeName, evalErr)
	}

	if !matched || winner.Remediation == nil {
		return nil, nil
	}

	if !winner.Remediation.Stopped() {
		return selectRuleSetAction(ctx, healthEventWithStatus, winner), nil
	}

	decision := &protos.RemediationDecision{RuleSet: winner.Common().Name, Stopped: true}

	if err := r.storeRemediationDecision(ctx, healthEventStore, eventWithToken, healthEventWithStatus,
		decision); err != nil {
		recordStopError(ctx, nodeName, "record_decision_error", err)

		return nil, err
	}

	slog.InfoContext(ctx, "Stop rule set matched, remediation will not run",
		"node", nodeName,
		"ruleSet", decision.GetRuleSet())

	return decision, nil
}

// selectRuleSetAction sets the action of the winner on the event and returns the decision.
func selectRuleSetAction(ctx context.Context, healthEventWithStatus *events.HealthEventDoc,
	winner config.RemediationRuleSet) *protos.RemediationDecision {
	healthEventWithStatus.RuleSet = winner.Common().Name
	healthEventWithStatus.Action = winner.Remediation.Action

	slog.InfoContext(ctx, "Rule set selected the remediation action",
		"node", healthEventWithStatus.HealthEvent.NodeName,
		"ruleSet", healthEventWithStatus.RuleSet,
		"action", healthEventWithStatus.Action,
		"eventAction", model.GetEffectiveActionName(healthEventWithStatus.HealthEvent))

	return &protos.RemediationDecision{RuleSet: healthEventWithStatus.RuleSet, Action: healthEventWithStatus.Action}
}

// readNodeForRuleSets reads the live Node that the rule sets evaluate. It returns a nil Node when
// the node is gone or when its quarantine no longer holds the event. The rule sets are not
// evaluated then, so a stale event records no stop, and the checks after this one close it.
func (r *FaultRemediationReconciler) readNodeForRuleSets(
	ctx context.Context,
	healthEventWithStatus *events.HealthEventDoc,
) (*corev1.Node, error) {
	nodeName := healthEventWithStatus.HealthEvent.NodeName

	node, err := r.readLiveNode(ctx, nodeName)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}

		recordStopError(ctx, nodeName, "node_read_error", err)

		return nil, err
	}

	active, err := activeQuarantineContainsEvent(node.GetAnnotations(), healthEventWithStatus.HealthEvent,
		healthEventWithStatus.ID)
	if err != nil {
		recordStopError(ctx, nodeName, "quarantine_state_check_error", err)

		return nil, fmt.Errorf("failed to read active quarantine events for node %s: %w", nodeName, err)
	}

	if !active {
		return nil, nil
	}

	return node, nil
}

// executeStop carries out a recorded stop. As for an event that gets a CR, the quarantine must
// still hold the event, and the log collector runs first, unless the node already reads
// remediation-stopped (see runLogCollectorForStop). The label moves for the stop (see
// markRemediationStopped), and the event is closed as not remediated. The stop records no
// remediation attempt. A failed write leaves the event open, and the retry restores the stop.
func (r *FaultRemediationReconciler) executeStop(
	ctx context.Context,
	healthEventWithStatus *events.HealthEventDoc,
	decision *protos.RemediationDecision,
	eventWithToken datastore.EventWithToken,
	watcherInstance datastore.ChangeStreamWatcher,
	healthEventStore datastore.HealthEventStore,
) (ctrl.Result, error) {
	ctx, span := tracing.StartSpan(ctx, "fault_remediation.execute_stop")
	defer span.End()

	nodeName := healthEventWithStatus.HealthEvent.NodeName

	span.SetAttributes(
		attribute.String("fault_remediation.status", "stopped"),
		attribute.String("fault_remediation.rule_set", decision.GetRuleSet()),
	)

	if res, err, done := r.tryCloseEventOutsideQuarantine(ctx, healthEventWithStatus, eventWithToken,
		watcherInstance, healthEventStore); done {
		return res, err
	}

	result, err := r.runLogCollectorForStop(ctx, healthEventWithStatus)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("error running log collector: %w", err)
	}

	if !result.IsZero() {
		return result, nil
	}

	if err := r.markRemediationStopped(ctx, nodeName, healthEventStore); err != nil {
		return ctrl.Result{}, err
	}

	if err := r.updateNodeRemediatedStatus(ctx, healthEventStore, eventWithToken, false); err != nil {
		recordStopError(ctx, nodeName, "update_status_error", err)

		return ctrl.Result{}, err
	}

	slog.InfoContext(ctx, "Remediation stopped by rule set",
		"node", nodeName,
		"ruleSet", decision.GetRuleSet())
	metrics.EventsProcessed.WithLabelValues(metrics.CRStatusStopped, nodeName).Inc()

	return r.markProcessedOrError(ctx, watcherInstance, eventWithToken, nodeName)
}

// runLogCollectorForStop runs the log collector for a stop, unless the node already reads
// remediation-stopped. Nothing remediates a stopped node, so its fault can keep firing, and a
// collector for each new event only adds one Job per event, as tryStopIfAlreadyCapped describes
// for a capped group. A partial recovery can set the label while the Job of this event still
// runs. That Job finishes on its own, but its result is not counted in the log collector metrics.
// A failed read runs the collector.
func (r *FaultRemediationReconciler) runLogCollectorForStop(
	ctx context.Context,
	healthEventWithStatus *events.HealthEventDoc,
) (ctrl.Result, error) {
	healthEvent := healthEventWithStatus.HealthEvent

	if r.Config.EnableLogCollector {
		node, err := r.readLiveNode(ctx, healthEvent.NodeName)
		if err != nil {
			slog.WarnContext(ctx, "Failed to read the node state label before log collection, running the collector",
				"node", healthEvent.NodeName,
				"error", err)
		} else if currentNodeStateLabel(node) == string(statemanager.RemediationStoppedLabelValue) {
			slog.InfoContext(ctx, "Node already reads remediation-stopped, skipping the log collector",
				"node", healthEvent.NodeName)

			return ctrl.Result{}, nil
		}
	}

	return r.runLogCollector(ctx, healthEvent, healthEventWithStatus.ID)
}

// markRemediationStopped moves the state label for a stop. From drain-succeeded or
// remediation-stopped, it moves to remediation-stopped. remediation-succeeded and
// remediation-failed are the outcome of another event of the session. That event may have
// recovered before this stop, and the label computed at its recovery did not count this stop, so
// the label is computed again from the active failures, as for a partial recovery. Any other value
// stays, so a remediation that another event started keeps its label. A deleted node has no label
// to move.
func (r *FaultRemediationReconciler) markRemediationStopped(
	ctx context.Context,
	nodeName string,
	healthEventStore datastore.HealthEventStore,
) error {
	remediationState, node, err := r.annotationManager.GetRemediationState(ctx, nodeName)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}

		recordStopError(ctx, nodeName, "get_remediation_state_error", err)

		return fmt.Errorf("failed to read node %s for the stop label: %w", nodeName, err)
	}

	switch currentNodeStateLabel(node) {
	case string(statemanager.RemediationSucceededLabelValue), string(statemanager.RemediationFailedLabelValue):
		if err := r.reconcilePartialRecoveryLabel(ctx, nodeName, node, remediationState,
			healthEventStore); err != nil {
			recordStopError(ctx, nodeName, "label_recompute_error", err)

			return err
		}

		return nil
	default:
		return r.moveLabelToStopped(ctx, nodeName)
	}
}

// moveLabelToStopped sets the state label to remediation-stopped when it is drain-succeeded or
// already remediation-stopped. Any other value stays. A deleted node has no label to move. An error
// after the label was written reports an unexpected transition, so the event goes on. Only a write
// that did not land is retried.
func (r *FaultRemediationReconciler) moveLabelToStopped(ctx context.Context, nodeName string) error {
	nodeModified, err := r.Config.StateManager.UpdateNVSentinelStateNodeLabelIfMatch(ctx, nodeName,
		statemanager.RemediationStoppedLabelValue,
		statemanager.DrainSucceededLabelValue, statemanager.RemediationStoppedLabelValue)
	if err == nil || apierrors.IsNotFound(err) {
		return nil
	}

	recordStopError(ctx, nodeName, "label_update_error", err)

	if nodeModified {
		return nil
	}

	return fmt.Errorf("failed to update node %s label to %s: %w", nodeName,
		statemanager.RemediationStoppedLabelValue, err)
}

// recordStopError logs, counts and traces an error of the stop path.
func recordStopError(ctx context.Context, nodeName, errorType string, err error) {
	slog.ErrorContext(ctx, "Error in the remediation stop path",
		"node", nodeName,
		"errorType", errorType,
		"error", err)
	metrics.ProcessingErrors.WithLabelValues(errorType, nodeName).Inc()

	span := tracing.SpanFromContext(ctx)
	tracing.RecordError(span, err)
	span.SetAttributes(
		attribute.String("fault_remediation.error.type", errorType),
		attribute.String("fault_remediation.error.message", err.Error()),
	)
}
