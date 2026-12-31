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
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	ctrl "sigs.k8s.io/controller-runtime"

	"github.com/nvidia/nvsentinel/commons/pkg/statemanager"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/annotation"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/common"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/crstatus"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/escalation"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/events"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/metrics"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
)

// cameBackMargin absorbs clock skew between the datastore and the controller of a maintenance CR (ADR-083). A health
// event stored less than this long after the CR finished counts as stored during the repair.
const cameBackMargin = 30 * time.Second

// ladderEvent holds what tryEscalation needs to finish an event.
type ladderEvent struct {
	prepared       *annotation.RemediationStateAnnotation
	doc            *events.HealthEventDoc
	eventWithToken datastore.EventWithToken
	watcher        datastore.ChangeStreamWatcher
	store          datastore.HealthEventStore
}

// selectAction sets the action of the event. A rule set's action wins: the event does not start or move a ladder, but
// it waits for a tier that still owns the node (see tryHoldForLadder). An event on an escalation ladder gets the action
// of its tier (see tryEscalation), and any other event its recorded or own action. It returns (result, err, true) when
// the escalation finishes the event.
func (r *FaultRemediationReconciler) selectAction(ctx context.Context, e ladderEvent) (ctrl.Result, error, bool) {
	if e.doc.RuleSet != "" {
		return r.tryHoldForLadder(ctx, e)
	}

	if res, err, done := r.tryEscalation(ctx, e); done {
		return res, err, true
	}

	if e.doc.Action == "" {
		e.doc.Action = events.SelectedAction(e.doc.HealthEvent, e.doc.HealthEventStatus.GetRemediationDecision().GetAction())
	}

	return ctrl.Result{}, nil, false
}

// handleRecoveredFault handles a healthy event that leaves the node quarantined. It clears the escalation of the fault
// first, and requeues the event while the CR of the current tier of the fault runs.
func (r *FaultRemediationReconciler) handleRecoveredFault(ctx context.Context, doc *events.HealthEventDoc,
	watcher datastore.ChangeStreamWatcher, eventWithToken datastore.EventWithToken,
	store datastore.HealthEventStore) (ctrl.Result, error) {
	if res, err := r.tryClearEscalation(ctx, doc); err != nil || !res.IsZero() {
		return res, err
	}

	return r.handlePartialRecoveryEvent(ctx, doc.HealthEvent.GetNodeName(), watcher, eventWithToken, store)
}

// tryEscalation moves the fault of the event along its escalation ladder in database mode (ADR-083). It returns
// (result, err, true) when it finishes the event itself: the current tier of the fault is still running or covers the
// event, or the ladder has ended. Otherwise it returns false. When the event starts or repeats a tier, it then sets
// the action and the tier of the event, and the rest of the reconcile creates the CR of the tier.
//
// It does nothing with escalation off, and for a fault without a ladder that has no escalation state.
func (r *FaultRemediationReconciler) tryEscalation(ctx context.Context, e ladderEvent) (ctrl.Result, error, bool) {
	if !r.Config.RemediationClient.GetConfig().Escalation.Enabled {
		return ctrl.Result{}, nil, false
	}

	state, res, err, done := r.escalationStateOf(ctx, e)
	if done {
		return res, err, true
	}

	key := escalation.Key(e.doc.HealthEvent)

	current, ok := state.Escalations[key]
	if !ok {
		r.startLadder(ctx, e.doc, key)

		return ctrl.Result{}, nil, false
	}

	return r.continueLadder(ctx, e, key, current)
}

// tryHoldForLadder returns (result, err, true) when the ladder of the fault keeps an event whose action a rule set
// selected. The rule set replaces the choice of the next tier. It does not take the node from a repair that has it:
//   - A tier whose CR runs holds the event, and a tier that succeeded closes an event stored during its repair.
//   - A tier that handed the node to the operator or to an external system keeps the node, until the external system
//     returns it.
//
// Otherwise the tier is over, also when it was the last one, and the action of the rule set runs.
func (r *FaultRemediationReconciler) tryHoldForLadder(ctx context.Context, e ladderEvent) (ctrl.Result, error, bool) {
	if !r.Config.RemediationClient.GetConfig().Escalation.Enabled {
		return ctrl.Result{}, nil, false
	}

	state, res, err, done := r.escalationStateOf(ctx, e)
	if done {
		return res, err, true
	}

	key := escalation.Key(e.doc.HealthEvent)

	current, ok := state.Escalations[key]
	if !ok {
		return ctrl.Result{}, nil, false
	}

	return r.holdForTier(ctx, e, key, current)
}

// holdForTier is tryHoldForLadder for a fault that is on its ladder.
func (r *FaultRemediationReconciler) holdForTier(ctx context.Context, e ladderEvent, key string,
	current annotation.EscalationState) (ctrl.Result, error, bool) {
	current, err := r.resolvePending(ctx, e.doc.HealthEvent.GetNodeName(), key, current)
	if err != nil {
		return ctrl.Result{}, err, true
	}

	if current.Request() == "" {
		res, err := r.endLadder(ctx, e, key, metrics.EscalationHeldHandoff)

		return res, err, true
	}

	crState, res, err, done := r.tierFailed(ctx, e, current)
	if done {
		return res, err, true
	}

	if escalation.IsHandoff(current.Action(), r.Config.RemediationClient.GetConfig().RemediationActions) &&
		!r.returnedByExternalSystem(current.Action(), crState) {
		res, err := r.endLadder(ctx, e, key, metrics.EscalationHeldLastTier)

		return res, err, true
	}

	return ctrl.Result{}, nil, false
}

// escalationStateOf returns the remediation state of the node of the event. It returns (nil, result, err, true) when
// the state cannot be read, or when the node is gone and the event is closed.
func (r *FaultRemediationReconciler) escalationStateOf(ctx context.Context, e ladderEvent) (
	*annotation.RemediationStateAnnotation, ctrl.Result, error, bool) {
	nodeName := e.doc.HealthEvent.GetNodeName()

	state := e.prepared

	var err error

	if state == nil {
		state, _, err = r.annotationManager.GetRemediationState(ctx, nodeName)
	}

	if apierrors.IsNotFound(err) {
		slog.WarnContext(ctx, "Node no longer exists, marking remediation event as stale", "node", nodeName)

		res, err := r.markEventTerminalAndProcessed(ctx, e.store, e.eventWithToken, e.watcher, nodeName, false)

		return nil, res, err, true
	}

	if err != nil {
		return nil, ctrl.Result{}, fmt.Errorf("failed to read the escalation state of node %s: %w", nodeName, err), true
	}

	return state, ctrl.Result{}, nil, false
}

// startLadder sets the first tier on an event with a ladder. A ladder from which every tier was dropped leaves the
// event as it is, so its action takes the path of an unsupported action.
func (r *FaultRemediationReconciler) startLadder(ctx context.Context, doc *events.HealthEventDoc, key string) {
	ladder := escalation.Ladder(doc.HealthEvent)
	if len(ladder) == 0 {
		return
	}

	tiers, drops := escalation.Filter(doc.HealthEvent, ladder, r.Config.RemediationClient.GetConfig().RemediationActions)
	for _, drop := range drops {
		slog.WarnContext(ctx, "Dropped a tier of the escalation ladder",
			"node", doc.HealthEvent.GetNodeName(), "fault", key, "action", drop.Action, "reason", drop.Reason)
		metrics.EscalationTiersDropped.WithLabelValues(drop.Action, drop.Reason).Inc()
	}

	if len(tiers) == 0 {
		return
	}

	doc.Action = tiers[0]
	doc.Escalation = &annotation.EscalationTier{Key: key, Ladder: tiers, Tier: 1}
}

// continueLadder handles an event of a fault that is on its ladder. The event does not start a repair of its own. It
// only shows that the fault is still there.
func (r *FaultRemediationReconciler) continueLadder(ctx context.Context, e ladderEvent, key string,
	current annotation.EscalationState) (ctrl.Result, error, bool) {
	nodeName := e.doc.HealthEvent.GetNodeName()

	current, err := r.resolvePending(ctx, nodeName, key, current)
	if err != nil {
		return ctrl.Result{}, err, true
	}

	// A tier with no CR is CONTACT_SUPPORT, which hands the node to the operator.
	if current.Request() == "" {
		res, err := r.endLadder(ctx, e, key, metrics.EscalationHeldHandoff)

		return res, err, true
	}

	if current.Ended {
		return r.continueEndedLadder(ctx, e, key, current)
	}

	state, res, err, done := r.tierFailed(ctx, e, current)
	if done {
		return res, err, true
	}

	if r.returnedByExternalSystem(current.Action(), state) {
		slog.InfoContext(ctx, "The external system returned the node and the fault is still there, repeating its tier",
			"node", nodeName, "fault", key, "tier", current.Tier, "action", current.Action(), "crState", state)
		repeatTier(e.doc, key, current)

		return ctrl.Result{}, nil, false
	}

	if current.Tier == len(current.Ladder) {
		res, err := r.endLadder(ctx, e, key, metrics.EscalationHeldLastTier)

		return res, err, true
	}

	next := annotation.EscalationTier{Key: key, Ladder: current.Ladder, Tier: current.Tier + 1, Follows: current.Request()}

	if next.Action() == protos.RecommendedAction_CONTACT_SUPPORT.String() {
		if err := r.annotationManager.RecordEscalationTier(ctx, nodeName, next, "", ""); err != nil {
			return ctrl.Result{}, err, true
		}

		metrics.EscalationTiersStarted.WithLabelValues(next.Action()).Inc()

		res, err := r.endLadder(ctx, e, key, metrics.EscalationHeldHandoff)

		return res, err, true
	}

	if !r.drainCoversTier(e.doc, next.Action()) {
		slog.WarnContext(ctx, "The drain of the fault does not cover its next tier, repeating the current tier",
			"node", nodeName, "fault", key, "tier", current.Tier, "action", current.Action(),
			"nextAction", next.Action())
		metrics.EscalationsHeld.WithLabelValues(metrics.EscalationHeldNarrowDrain).Inc()
		repeatTier(e.doc, key, current)

		return ctrl.Result{}, nil, false
	}

	slog.InfoContext(ctx, "Moving the fault to the next tier of its escalation ladder",
		"node", nodeName, "fault", key, "tier", next.Tier, "action", next.Action(), "failedAction", current.Action())

	e.doc.Action = next.Action()
	e.doc.Escalation = &next
	e.doc.Escalated = true

	return ctrl.Result{}, nil, false
}

// continueEndedLadder handles an event of a fault whose ladder ended. The fault stays with the operator, except after
// an ExternalRemediationRequest that failed and was then deleted: the deletion gives the node back to NVSentinel, so
// the fault gets a new request, as without a ladder.
func (r *FaultRemediationReconciler) continueEndedLadder(ctx context.Context, e ladderEvent, key string,
	current annotation.EscalationState) (ctrl.Result, error, bool) {
	if escalation.IsHandoff(current.Action(), r.Config.RemediationClient.GetConfig().RemediationActions) {
		state, _, err := r.Config.RemediationClient.GetStatusChecker().GetCRResult(ctx, current.Action(),
			current.Request(), current.Group)
		if err != nil {
			return ctrl.Result{}, fmt.Errorf("failed to read the CR of escalation tier %d: %w", current.Tier, err), true
		}

		if r.returnedByExternalSystem(current.Action(), state) {
			slog.InfoContext(ctx, "The failed external request was deleted and the fault is still there, repeating its tier",
				"node", e.doc.HealthEvent.GetNodeName(), "fault", key, "tier", current.Tier, "action", current.Action())
			repeatTier(e.doc, key, current)

			return ctrl.Result{}, nil, false
		}
	}

	res, err := r.endLadder(ctx, e, key, metrics.EscalationHeldLastTier)

	return res, err, true
}

// repeatTier sets the current tier of the fault on the event, so that the rest of the reconcile creates a new CR of
// the tier. The attempt cap counts the repeat.
func repeatTier(doc *events.HealthEventDoc, key string,
	current annotation.EscalationState) {
	doc.Action = current.Action()
	doc.Escalation = &annotation.EscalationTier{Key: key, Ladder: current.Ladder, Tier: current.Tier,
		Follows: current.Request()}
}

// returnedByExternalSystem reports whether the tier is an ExternalRemediationRequest that gave the node back to
// NVSentinel: the request succeeded, or someone deleted it. As without a ladder, a fault that is still there then gets
// a new request. A request that failed leaves the node with the external system.
func (r *FaultRemediationReconciler) returnedByExternalSystem(action string, state crstatus.CRState) bool {
	if action == protos.RecommendedAction_CONTACT_SUPPORT.String() ||
		!escalation.IsHandoff(action, r.Config.RemediationClient.GetConfig().RemediationActions) {
		return false
	}

	return state == crstatus.CRStateSucceeded || state == crstatus.CRStateNotFound
}

// tierFailed reads the CR of the current tier of the fault. It returns the state of the CR when the event shows that
// the tier did not fix the fault: the CR failed or is gone, or the CR succeeded and the event was stored after the CR
// finished. It returns (state, result, err, true) when it finishes the event: the CR is still running, or it
// succeeded and the event was stored during the repair.
func (r *FaultRemediationReconciler) tierFailed(ctx context.Context, e ladderEvent,
	current annotation.EscalationState) (crstatus.CRState, ctrl.Result, error, bool) {
	nodeName := e.doc.HealthEvent.GetNodeName()
	request := current.Request()

	statusChecker := r.Config.RemediationClient.GetStatusChecker()

	state, finishedAt, err := statusChecker.GetCRResult(ctx, current.Action(), request, current.Group)
	if err != nil {
		return state, ctrl.Result{}, fmt.Errorf("failed to read the CR of escalation tier %d: %w", current.Tier, err),
			true
	}

	switch state {
	case crstatus.CRStateInProgress:
		res, err := r.handleExistingCRInProgress(ctx, nodeName, request)

		return state, res, err, true
	case crstatus.CRStateSucceeded:
		if !cameBack(e.doc.CreatedAt, finishedAt) {
			res, err := r.handleExistingCRSkip(ctx, e.eventWithToken, e.watcher, e.store, nodeName, request, true)

			return state, res, err, true
		}
	case crstatus.CRStateFailed, crstatus.CRStateNotFound:
	}

	return state, ctrl.Result{}, nil, false
}

// cameBack reports whether an event stored at storedAt shows that the fault came back after a repair that finished
// at finishedAt. An event stored during the repair, or less than cameBackMargin after it, does not. Nor does any event
// when the CR has no finish time, so that no wider action starts without proof that the repair is over.
func cameBack(storedAt, finishedAt time.Time) bool {
	if storedAt.IsZero() || finishedAt.IsZero() {
		return false
	}

	return storedAt.After(finishedAt.Add(cameBackMargin))
}

// drainCoversTier reports whether the drain of the event covers the action. An action whose group cannot be computed
// counts as covered, so that the rest of the reconcile handles it as for any other action.
func (r *FaultRemediationReconciler) drainCoversTier(doc *events.HealthEventDoc, action string) bool {
	groupConfig, err := common.GetGroupConfigForAction(r.Config.RemediationClient.GetConfig().RemediationActions,
		action, doc.HealthEvent)
	if err != nil || groupConfig == nil {
		return true
	}

	return drainCoversAction(doc.HealthEventStatus.GetDrainDecision(), groupConfig)
}

// endLadder records that the ladder of the fault ended, labels the node remediation-failed and closes the event
// without remediation: the node stays with the operator. It does so only while fault-quarantine still holds the fault
// of the event. The record keeps the label remediation-failed when the label is computed again after another fault
// recovers. The label is written again on each event, because fault-quarantine and node-drainer write the label again
// as new events arrive.
func (r *FaultRemediationReconciler) endLadder(ctx context.Context, e ladderEvent, key,
	reason string) (ctrl.Result, error) {
	nodeName := e.doc.HealthEvent.GetNodeName()

	// As before a CR is created: an event of a fault that fault-quarantine no longer holds does not act on the node,
	// which can be held for another fault.
	if res, err, done := r.tryCloseEventOutsideQuarantine(ctx, e.doc, e.eventWithToken, e.watcher, e.store); done {
		return res, err
	}

	if err := r.annotationManager.EndEscalation(ctx, nodeName, key); err != nil {
		return ctrl.Result{}, err
	}

	slog.WarnContext(ctx, "The escalation ladder of the fault ended, leaving the node to the operator",
		"node", nodeName, "fault", key, "reason", reason)
	metrics.EscalationsHeld.WithLabelValues(reason).Inc()
	metrics.EventsProcessed.WithLabelValues(metrics.CRStatusSkipped, nodeName).Inc()

	if _, err := r.Config.StateManager.UpdateNVSentinelStateNodeLabel(ctx, nodeName,
		statemanager.RemediationFailedLabelValue, false); err != nil {
		metrics.ProcessingErrors.WithLabelValues("label_update_error", nodeName).Inc()

		return ctrl.Result{}, fmt.Errorf("failed to label node %s as remediation-failed: %w", nodeName, err)
	}

	return r.markEventTerminalAndProcessed(ctx, e.store, e.eventWithToken, e.watcher, nodeName, false)
}

// tryClearEscalation clears the escalation of each fault that a healthy event clears. It returns a result to requeue
// the event with while the CR of the current tier of such a fault still runs, so that the state is cleared after the
// CR finishes. A deleted node has nothing to clear, and the recovery handler closes the event.
func (r *FaultRemediationReconciler) tryClearEscalation(ctx context.Context,
	doc *events.HealthEventDoc) (ctrl.Result, error) {
	if !r.Config.RemediationClient.GetConfig().Escalation.Enabled {
		return ctrl.Result{}, nil
	}

	nodeName := doc.HealthEvent.GetNodeName()

	state, _, err := r.annotationManager.GetRemediationState(ctx, nodeName)
	if apierrors.IsNotFound(err) {
		return ctrl.Result{}, nil
	}

	if err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to read the escalation state of node %s: %w", nodeName, err)
	}

	for key, current := range state.Escalations {
		if !escalation.Clears(key, doc.HealthEvent) {
			continue
		}

		if res, err := r.clearFault(ctx, nodeName, key, current); err != nil || !res.IsZero() {
			return res, err
		}
	}

	return ctrl.Result{}, nil
}

// clearFault clears the escalation of the fault with the key, or returns a result to requeue the event with while the
// CR of the current tier of the fault runs.
func (r *FaultRemediationReconciler) clearFault(ctx context.Context, nodeName, key string,
	current annotation.EscalationState) (ctrl.Result, error) {
	current, err := r.resolvePending(ctx, nodeName, key, current)
	if err != nil {
		return ctrl.Result{}, err
	}

	if request := current.Request(); request != "" {
		crState, _, err := r.Config.RemediationClient.GetStatusChecker().GetCRResult(ctx, current.Action(),
			request, current.Group)
		if err != nil {
			return ctrl.Result{}, fmt.Errorf("failed to read the CR of escalation tier %d: %w", current.Tier, err)
		}

		if crState == crstatus.CRStateInProgress {
			return r.handleExistingCRInProgress(ctx, nodeName, request)
		}
	}

	return ctrl.Result{}, r.annotationManager.ClearEscalation(ctx, nodeName, key)
}

// resolvePending returns the state of the fault with its pending request resolved. A pending CR that exists becomes
// the CR of its tier, and the record of the tier is written again: the earlier write failed after the CR was created.
// A pending CR that does not exist was never created, so the state stays on its tier, and the next request gets the
// same name.
func (r *FaultRemediationReconciler) resolvePending(ctx context.Context, nodeName, key string,
	current annotation.EscalationState) (annotation.EscalationState, error) {
	pending := current.Pending
	if pending == nil {
		return current, nil
	}

	state, _, err := r.Config.RemediationClient.GetStatusChecker().GetCRResult(ctx, current.Ladder[pending.Tier-1],
		pending.Request, pending.Group)
	if err != nil {
		return current, fmt.Errorf("failed to read the pending CR of escalation tier %d: %w", pending.Tier, err)
	}

	if state == crstatus.CRStateNotFound {
		current.Pending = nil

		return current, nil
	}

	slog.InfoContext(ctx, "Recording the CR of an escalation tier that was created without its record",
		"node", nodeName, "fault", key, "tier", pending.Tier, "crName", pending.Request)

	if err := r.recordAdoptedRequest(ctx, nodeName, key, current.Ladder, *pending); err != nil {
		return current, err
	}

	return current.WithRequest(current.Ladder, *pending), nil
}

// recordAdoptedRequest writes the records that the failed write left out: the tier of the fault and, as for any CR,
// the CR of its equivalence group, which events of other faults in the group check before they create a CR. If
// another fault created a CR in the group meanwhile and that CR still runs, the group keeps that CR, so that the
// events of other faults keep waiting for it.
func (r *FaultRemediationReconciler) recordAdoptedRequest(ctx context.Context, nodeName, key string, ladder []string,
	pending annotation.EscalationRequest) error {
	tier := annotation.EscalationTier{Key: key, Ladder: ladder, Tier: pending.Tier}

	held, err := r.groupHeldByAnotherCR(ctx, nodeName, pending)
	if err != nil {
		return err
	}

	if pending.Group == "" || held {
		return r.annotationManager.RecordEscalationTier(ctx, nodeName, tier, pending.Request, pending.Group)
	}

	return r.annotationManager.UpdateRemediationState(ctx, nodeName, pending.Group, pending.Request, tier.Action(),
		&tier)
}

// groupHeldByAnotherCR reports whether the equivalence group of the pending request records another CR that is still
// in progress.
func (r *FaultRemediationReconciler) groupHeldByAnotherCR(ctx context.Context, nodeName string,
	pending annotation.EscalationRequest) (bool, error) {
	if pending.Group == "" {
		return false, nil
	}

	state, _, err := r.annotationManager.GetRemediationState(ctx, nodeName)
	if err != nil {
		return false, fmt.Errorf("failed to read the remediation state of node %s: %w", nodeName, err)
	}

	owner := state.EquivalenceGroups[pending.Group]
	if owner.MaintenanceCR == "" || owner.MaintenanceCR == pending.Request {
		return false, nil
	}

	crState, _, err := r.Config.RemediationClient.GetStatusChecker().GetCRResult(ctx, owner.ActionName,
		owner.MaintenanceCR, pending.Group)
	if err != nil {
		return false, fmt.Errorf("failed to read the CR of equivalence group %s: %w", pending.Group, err)
	}

	return crState == crstatus.CRStateInProgress, nil
}
