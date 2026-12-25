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

package reconciler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	oteltrace "go.opentelemetry.io/otel/trace"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/source"

	"github.com/nvidia/nvsentinel/commons/pkg/eventutil"
	"github.com/nvidia/nvsentinel/commons/pkg/ruleset"
	"github.com/nvidia/nvsentinel/commons/pkg/statemanager"
	"github.com/nvidia/nvsentinel/commons/pkg/tracing"
	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	fqcommon "github.com/nvidia/nvsentinel/fault-quarantine/pkg/common"
	fqannotation "github.com/nvidia/nvsentinel/fault-quarantine/pkg/healthEventsAnnotation"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/annotation"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/common"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/config"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/crstatus"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/escalation"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/events"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/metrics"
	"github.com/nvidia/nvsentinel/fault-remediation/pkg/remediation"
	nvstoreclient "github.com/nvidia/nvsentinel/store-client/pkg/client"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
	"github.com/nvidia/nvsentinel/store-client/pkg/query"
	"github.com/nvidia/nvsentinel/store-client/pkg/utils"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	coldStartBatchSize = 1000

	// defaultInProgressRequeueDelay is how often an event held behind an equivalent
	// in-progress maintenance CR is re-evaluated for a terminal CR state.
	defaultInProgressRequeueDelay = 30 * time.Second
)

type ReconcilerConfig struct {
	DataStoreConfig    datastore.DataStoreConfig
	TokenConfig        nvstoreclient.TokenConfig
	Pipeline           datastore.Pipeline
	RemediationClient  remediation.FaultRemediationClientInterface
	StateManager       statemanager.StateManager
	NodeReader         client.Reader
	EnableLogCollector bool
	UpdateMaxRetries   int
	UpdateRetryDelay   time.Duration
	StartFresh         bool
	ColdStartAfterTime time.Time
	// InProgressRequeueDelay overrides how often events held behind an in-progress
	// maintenance CR are re-evaluated. Zero uses defaultInProgressRequeueDelay.
	InProgressRequeueDelay time.Duration
	// RuleSets are the compiled ruleSets of the configuration. nil or empty stops nothing.
	RuleSets *ruleset.Evaluator[config.RemediationRuleSet]
}

// FaultRemediationReconciler reconciles health events from a datastore change stream
// and manages fault remediation lifecycle. It supports both standalone execution
// and controller-runtime managed operation via SetupWithManager.
type FaultRemediationReconciler struct {
	client.Client
	ds                datastore.DataStore
	Watcher           datastore.ChangeStreamWatcher
	healthEventStore  datastore.HealthEventStore
	Config            ReconcilerConfig
	annotationManager annotation.NodeAnnotationManagerInterface
	dryRun            bool
	coldStartCh       chan event.TypedGenericEvent[reconcileRequest]
	eventSessions     sync.Map

	// nodeStore and counted serve the NodeStore loop of Kubernetes mode (ADR-067). They stay zero with a database.
	nodeStore datastore.NodeStore
	// counted holds, by node name, the event IDs of the open faults whose unsupported action or spent attempts the
	// loop counted. Only the one worker of the loop uses it.
	counted map[string]map[string]bool
}

type eventTraceSession struct {
	span oteltrace.Span
}

// NewFaultRemediationReconciler creates a new FaultRemediationReconciler with the provided dependencies.
func NewFaultRemediationReconciler(
	ds datastore.DataStore,
	watcher datastore.ChangeStreamWatcher,
	healthEventStore datastore.HealthEventStore,
	config ReconcilerConfig,
	dryRun bool,
) *FaultRemediationReconciler {
	if dryRun && config.StateManager != nil {
		config.StateManager = statemanager.NewDryRunStateManager(config.StateManager)
	}

	return &FaultRemediationReconciler{
		ds:                ds,
		Watcher:           watcher,
		healthEventStore:  healthEventStore,
		Config:            config,
		annotationManager: config.RemediationClient.GetAnnotationManager(),
		dryRun:            dryRun,
	}
}

// reconcileEvent processes a single health event loaded from the datastore.
// It parses the event, determines the appropriate action (cancellation or remediation),
// and returns a result instructing controller-runtime on requeue behavior.
func (r *FaultRemediationReconciler) reconcileEvent(
	ctx context.Context,
	event *datastore.EventWithToken,
) (result ctrl.Result, reconcileErr error) {
	start := time.Now()

	slog.InfoContext(ctx, "Reconciling Event")

	defer func() {
		metrics.EventHandlingDuration.Observe(time.Since(start).Seconds())
	}()

	metrics.TotalEventsReceived.Inc()

	healthEventWithStatus, err := r.parseHealthEvent(ctx, *event, r.Watcher)
	if err != nil {
		return ctrl.Result{}, nil
	}

	// Safety checks for nil pointers
	if healthEventWithStatus.HealthEvent == nil {
		slog.WarnContext(ctx, "HealthEvent is nil, skipping processing")
		return ctrl.Result{}, nil
	}

	traceID := tracing.TraceIDFromMetadata(healthEventWithStatus.HealthEvent.GetMetadata())
	parentSpanID := tracing.ParentSpanID(healthEventWithStatus.HealthEventStatus.SpanIds, tracing.ServiceNodeDrainer)
	sessionCtx, session := r.startOrReuseEventSession(ctx,
		traceID,
		parentSpanID,
		healthEventWithStatus.ID,
	)

	defer func() {
		r.completeEventSession(healthEventWithStatus.ID, session, result, reconcileErr)
	}()

	ctx, span := tracing.StartSpan(sessionCtx, "fault_remediation.reconcile")

	defer span.End()

	// Add health event attributes to span (nil-safe: span and optional status fields)
	tracing.AddHealthEventStatusAttributes(
		span, healthEventWithStatus.HealthEventStatus, healthEventWithStatus.ID)
	nodeQuarantined := healthEventWithStatus.HealthEventStatus.NodeQuarantined

	if nodeQuarantined == string(model.UnQuarantined) || nodeQuarantined == string(model.Cancelled) {
		return r.handleCancellationEvent(
			ctx, &healthEventWithStatus, r.Watcher, *event, r.healthEventStore)
	}

	return r.handleRemediationEvent(ctx, &healthEventWithStatus, *event, r.Watcher, r.healthEventStore)
}

func (r *FaultRemediationReconciler) startOrReuseEventSession(
	ctx context.Context,
	traceID, parentSpanID, eventID string,
) (context.Context, *eventTraceSession) {
	if val, ok := r.eventSessions.Load(eventID); ok {
		session := val.(*eventTraceSession)
		if session != nil && session.span != nil {
			return oteltrace.ContextWithSpan(ctx, session.span), session
		}
	}

	sessionCtx, sessionSpan := tracing.StartSpanWithLinkFromTraceContext(
		ctx, traceID, parentSpanID, "fault_remediation.event_received")
	session := &eventTraceSession{span: sessionSpan}

	r.eventSessions.Store(eventID, session)

	return sessionCtx, session
}

func (r *FaultRemediationReconciler) completeEventSession(
	eventID string,
	session *eventTraceSession,
	result ctrl.Result,
	reconcileErr error,
) {
	// Keep the lifecycle span open while controller-runtime is still retrying/requeueing.
	if reconcileErr != nil || result.RequeueAfter > 0 {
		return
	}

	val, ok := r.eventSessions.Load(eventID)
	if !ok {
		return
	}

	current := val.(*eventTraceSession)
	if current != session || current == nil || current.span == nil {
		return
	}

	current.span.End()
	r.eventSessions.Delete(eventID)
}

// noRemediationNeeded reports whether the event needs no remediation: its recommended action is
// NONE, or it is already remediated. It does not read the remediation configuration.
func noRemediationNeeded(ctx context.Context, healthEventWithStatus model.HealthEventWithStatus) bool {
	span := tracing.SpanFromContext(ctx)

	if model.GetEffectiveAction(healthEventWithStatus.HealthEvent) == protos.RecommendedAction_NONE {
		slog.InfoContext(ctx, "Skipping event for node: recommended action is NONE (no remediation needed)",
			"node", healthEventWithStatus.HealthEvent.NodeName)

		span.SetAttributes(
			attribute.String("fault_remediation.skip_reason", "recommended_action_none"),
		)

		return true
	}

	if healthEventWithStatus.HealthEventStatus != nil && healthEventWithStatus.HealthEventStatus.FaultRemediated != nil &&
		healthEventWithStatus.HealthEventStatus.FaultRemediated.GetValue() {
		span.SetAttributes(
			attribute.String("fault_remediation.skip_reason", "already_remediated"),
		)

		return true
	}

	return false
}

// trySkipFinishedEvent acknowledges an event that needs no remediation, using only checks that
// do not need an equivalence group: the current datastore record, then the node's live
// quarantine. The caller has already checked the event snapshot with noRemediationNeeded.
func (r *FaultRemediationReconciler) trySkipFinishedEvent(
	ctx context.Context,
	healthEventWithStatus *events.HealthEventDoc,
	eventWithToken datastore.EventWithToken,
	watcherInstance datastore.ChangeStreamWatcher,
	healthEventStore datastore.HealthEventStore,
	nodeName string,
) (ctrl.Result, error, bool) {
	if res, err, done := r.trySkipResolvedEvent(ctx, healthEventStore, eventWithToken, watcherInstance,
		healthEventWithStatus.HealthEvent, healthEventWithStatus.ID); done {
		return res, err, true
	}

	// The event's own record can still read Quarantined after fault-quarantine recovered the
	// node, so also check the live quarantine. A failed check is retried and counted as its own
	// error, not as an entity selection failure.
	active, checkErr := r.nodeHasActiveQuarantine(ctx, healthEventWithStatus.HealthEvent,
		healthEventWithStatus.ID)
	if checkErr != nil {
		metrics.ProcessingErrors.WithLabelValues("quarantine_state_check_error", nodeName).Inc()
		tracing.RecordError(tracing.SpanFromContext(ctx), checkErr)

		return ctrl.Result{}, fmt.Errorf("checking quarantine of node %s for event %s: %w", nodeName,
			healthEventWithStatus.ID, checkErr), true
	}

	if active {
		return ctrl.Result{}, nil, false
	}

	if err := safeMarkProcessed(ctx, watcherInstance, eventWithToken.ResumeToken, nodeName); err != nil {
		return ctrl.Result{}, err, true
	}

	return ctrl.Result{}, nil, true
}

// handleUnsupportedAction handles an event whose action has no remediation configuration. When
// the node is still quarantined for the event, it labels the node remediation-failed.
func (r *FaultRemediationReconciler) handleUnsupportedAction(ctx context.Context,
	healthEventWithStatus model.HealthEventWithStatus,
	recordID string,
	actionName string,
) error {
	nodeName := healthEventWithStatus.HealthEvent.NodeName
	span := tracing.SpanFromContext(ctx)

	slog.Info("Unsupported recommended action for node",
		"action", actionName,
		"node", nodeName)

	span.SetAttributes(
		attribute.String("fault_remediation.skip_reason", "unsupported_action"),
	)

	activeQuarantine, err := r.nodeHasActiveQuarantine(ctx, healthEventWithStatus.HealthEvent, recordID)
	if err != nil {
		tracing.RecordError(span, err)
		span.SetAttributes(
			attribute.String("fault_remediation.error.type", "quarantine_state_check_error"),
			attribute.String("fault_remediation.error.message", err.Error()),
		)

		return err
	}

	metrics.TotalUnsupportedRemediationActions.WithLabelValues(actionName, nodeName).Inc()

	if !activeQuarantine {
		slog.InfoContext(ctx, "Skipping remediation-failed label for node without an active quarantine",
			"action", actionName,
			"node", nodeName)
		span.SetAttributes(
			attribute.String("fault_remediation.skip_reason", "unsupported_action_stale_event"),
		)

		return nil
	}

	nodeModified, err := r.Config.StateManager.UpdateNVSentinelStateNodeLabel(ctx,
		healthEventWithStatus.HealthEvent.NodeName,
		statemanager.RemediationFailedLabelValue, false)
	if err != nil {
		slog.ErrorContext(ctx, "Error updating node label",
			"label", statemanager.RemediationFailedLabelValue,
			"nodeModified", nodeModified,
			"error", err)
		tracing.RecordError(span, err)
		span.SetAttributes(
			attribute.String("fault_remediation.error.type", "label_update_error"),
			attribute.String("fault_remediation.error.message", err.Error()),
		)
		metrics.ProcessingErrors.WithLabelValues("label_update_error",
			healthEventWithStatus.HealthEvent.NodeName).Inc()

		if !nodeModified {
			return fmt.Errorf("failed to label unsupported remediation action for node %s: %w", nodeName, err)
		}
	}

	return nil
}

// nodeHasActiveQuarantine checks the current node rather than trusting persisted event status.
// It requires the same failure to remain in the live quarantine annotation so an event from an
// older quarantine session cannot affect a newer, unrelated session. recordID is the key of the
// event's datastore record, which fault-quarantine writes as the id of the annotation entry.
func (r *FaultRemediationReconciler) nodeHasActiveQuarantine(
	ctx context.Context,
	healthEvent *protos.HealthEvent,
	recordID string,
) (bool, error) {
	if healthEvent == nil {
		return false, fmt.Errorf("health event is nil")
	}

	node, err := r.readLiveNode(ctx, healthEvent.NodeName)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}

		return false, fmt.Errorf("failed to get live node state for %s: %w", healthEvent.NodeName, err)
	}

	active, err := activeQuarantineContainsEvent(node.GetAnnotations(), healthEvent, recordID)
	if err != nil {
		return false, fmt.Errorf(
			"failed to read active quarantine events for node %s: %w", healthEvent.NodeName, err)
	}

	return active, nil
}

// readLiveNode uses the API reader to bypass the informer cache.
func (r *FaultRemediationReconciler) readLiveNode(ctx context.Context, nodeName string) (*corev1.Node, error) {
	node := &corev1.Node{}
	if err := r.Config.NodeReader.Get(ctx, client.ObjectKey{Name: nodeName}, node); err != nil {
		return nil, fmt.Errorf("failed to read node %s from the API: %w", nodeName, err)
	}

	return node, nil
}

// activeQuarantineSessionTime returns the earliest GeneratedTimestamp among active faults in the
// live node's quarantineHealthEvent annotation, or fallback if unavailable. Binding CRs and
// attempt counters to this time ensures a CR recorded in the gap after a healthy report reaches
// the datastore—but before fault-quarantine processes it—is still owned by the ended quarantine.
func (r *FaultRemediationReconciler) activeQuarantineSessionTime(
	ctx context.Context,
	nodeName string,
	fallback time.Time,
) time.Time {
	if r.Config.NodeReader == nil {
		return fallback
	}

	node, err := r.readLiveNode(ctx, nodeName)
	if err != nil {
		return fallback
	}

	activeEvents, err := activeQuarantineEvents(node.GetAnnotations())
	if err != nil || len(activeEvents) == 0 {
		return fallback
	}

	earliest := fallback

	for _, activeEvent := range activeEvents {
		ts := activeEvent.GetGeneratedTimestamp()
		if ts == nil {
			continue
		}

		t := ts.AsTime().UTC()
		if earliest.IsZero() || t.Before(earliest) {
			earliest = t
		}
	}

	return earliest
}

// runLogCollector runs log collector for non-NONE actions if enabled
func (r *FaultRemediationReconciler) runLogCollector(
	ctx context.Context,
	healthEvent *protos.HealthEvent,
	eventUID string,
) (ctrl.Result, error) {
	if model.GetEffectiveAction(healthEvent) == protos.RecommendedAction_NONE || !r.Config.EnableLogCollector {
		return ctrl.Result{}, nil
	}

	ctx, span := tracing.StartSpan(ctx, "fault_remediation.log_collector")
	defer span.End()

	slog.InfoContext(ctx, "Log collector feature enabled; running log collector for node",
		"node", healthEvent.NodeName)

	result, err := r.Config.RemediationClient.RunLogCollectorJob(ctx, healthEvent.NodeName, eventUID)
	if err != nil {
		slog.ErrorContext(ctx, "Log collector job failed to launch for node",
			"node", healthEvent.NodeName,
			"error", err)
		tracing.RecordError(span, err)
		span.SetAttributes(
			attribute.String("fault_remediation.error.type", "log_collector_launch_error"),
			attribute.String("fault_remediation.error.message", err.Error()),
		)

		return ctrl.Result{}, fmt.Errorf("failed to launch log collector on node: %w", err)
	}

	return result, nil
}

// performRemediation attempts to create maintenance resource with retries
func (r *FaultRemediationReconciler) performRemediation(ctx context.Context,
	healthEventWithStatus *events.HealthEventDoc, groupConfig *common.EquivalenceGroupConfig) (string, error) {
	nodeName := healthEventWithStatus.HealthEvent.NodeName

	ctx, span := tracing.StartSpan(ctx, "fault_remediation.perform_remediation")
	defer span.End()

	if err := r.writeRemediatingLabel(ctx, span, healthEventWithStatus); err != nil {
		return "", err
	}

	healthEventData := &events.HealthEventData{
		ID:                    healthEventWithStatus.ID,
		HealthEventWithStatus: healthEventWithStatus.HealthEventWithStatus,
		RequestName:           healthEventWithStatus.RequestName,
		Action:                healthEventWithStatus.ActionName(),
		Escalation:            healthEventWithStatus.Escalation,
	}

	remediationLabelValue := statemanager.RemediationSucceededLabelValue

	crName, createMaintenanceResourceError := r.Config.RemediationClient.CreateMaintenanceResource(ctx,
		healthEventData, groupConfig)
	if createMaintenanceResourceError != nil {
		metrics.ProcessingErrors.WithLabelValues("cr_creation_failed", nodeName).Inc()
		tracing.RecordError(span, createMaintenanceResourceError)
		span.SetAttributes(
			attribute.String("fault_remediation.error.type", "cr_creation_failed"),
			attribute.String("fault_remediation.error.message", createMaintenanceResourceError.Error()),
		)

		remediationLabelValue = statemanager.RemediationFailedLabelValue
		// don't throw error yet so we can update state
	}

	nodeModified, err := r.Config.StateManager.UpdateNVSentinelStateNodeLabel(ctx,
		healthEventWithStatus.HealthEvent.NodeName,
		remediationLabelValue, false)
	if err != nil {
		slog.ErrorContext(ctx, "Error updating node label",
			"label", remediationLabelValue,
			"nodeModified", nodeModified,
			"error", err)
		metrics.ProcessingErrors.WithLabelValues("label_update_error", nodeName).Inc()
		tracing.RecordError(span, err)
		span.SetAttributes(
			attribute.String("fault_remediation.error.type", "label_update_error"),
			attribute.String("fault_remediation.error.message", err.Error()),
		)

		if !nodeModified {
			return "", errors.Join(createMaintenanceResourceError, err)
		}
	}

	if createMaintenanceResourceError != nil {
		return "", fmt.Errorf("error creating maintenance resource: %w", createMaintenanceResourceError)
	}

	if healthEventWithStatus.Escalated {
		metrics.EscalationTiersStarted.WithLabelValues(healthEventWithStatus.ActionName()).Inc()
	}

	return crName, nil
}

// writeRemediatingLabel updates the state label to remediating. A label written with an unexpected transition is not
// an error, as in shouldSkipEvent and reconcilePartialRecoveryLabel, while the live quarantine still holds the event.
// The transition shows that the label changed after tryCloseEventOutsideQuarantine checked the quarantine, for
// example because the quarantine ended and removed the label, so the quarantine is checked again before the CR.
func (r *FaultRemediationReconciler) writeRemediatingLabel(ctx context.Context, span oteltrace.Span,
	healthEventWithStatus *events.HealthEventDoc) error {
	nodeName := healthEventWithStatus.HealthEvent.NodeName

	nodeModified, err := r.Config.StateManager.UpdateNVSentinelStateNodeLabel(ctx, nodeName,
		statemanager.RemediatingLabelValue, false)
	if err == nil {
		return nil
	}

	slog.ErrorContext(ctx, "Error updating node label to remediating",
		"nodeModified", nodeModified,
		"error", err)
	metrics.ProcessingErrors.WithLabelValues("label_update_error", nodeName).Inc()

	tracing.RecordError(span, err)
	span.SetAttributes(
		attribute.String("fault_remediation.error.type", "label_update_error"),
		attribute.String("fault_remediation.error.message", err.Error()),
	)

	if !nodeModified {
		return fmt.Errorf("error updating node label to remediating: %w", err)
	}

	active, checkErr := r.nodeHasActiveQuarantine(ctx, healthEventWithStatus.HealthEvent, healthEventWithStatus.ID)
	if checkErr != nil {
		return fmt.Errorf("failed to check the quarantine of node %s: %w", nodeName, checkErr)
	}

	if !active {
		return fmt.Errorf("error updating node label to remediating, the quarantine no longer holds the event: %w", err)
	}

	return nil
}

// handleCancellationEvent handles node unquarantine and cancellation events by clearing
// annotations and writing a completion marker so the event is excluded from cold start
// queries on future restarts. Cleanup is scoped to the quarantine session that the event
// ended so an old UnQuarantined or Cancelled event cannot close events or clear state
// belonging to a newer quarantine session.
func (r *FaultRemediationReconciler) handleCancellationEvent(
	ctx context.Context,
	healthEventWithStatus *events.HealthEventDoc,
	watcherInstance datastore.ChangeStreamWatcher,
	eventWithToken datastore.EventWithToken,
	healthEventStore datastore.HealthEventStore,
) (ctrl.Result, error) {
	ctx, span := tracing.StartSpan(ctx, "fault_remediation.cancellation_event")
	defer span.End()

	nodeName := healthEventWithStatus.HealthEvent.NodeName
	status := model.Status(healthEventWithStatus.HealthEventStatus.NodeQuarantined)
	stopped := healthEventWithStatus.HealthEventStatus.GetRemediationDecision().GetStopped()

	slog.InfoContext(ctx, "Cancellation event received, clearing remediation state for ended session",
		"node", nodeName,
		"status", status)

	remediationState, node, err := r.readCancellationNodeState(ctx, nodeName)
	if err != nil {
		if apierrors.IsNotFound(err) {
			slog.WarnContext(ctx, "Node no longer exists, marking cancellation event as terminal", "node", nodeName)

			return r.markEventTerminalAndProcessed(ctx, healthEventStore, eventWithToken, watcherInstance, nodeName,
				!stopped)
		}

		slog.ErrorContext(ctx, "Failed to get remediation state for node",
			"node", nodeName,
			"error", err)
		tracing.RecordError(span, err)
		span.SetAttributes(
			attribute.String("fault_remediation.error.type", "get_remediation_state_error"),
			attribute.String("fault_remediation.error.message", err.Error()),
		)

		return ctrl.Result{}, fmt.Errorf("failed to get remediation state for node: %w", err)
	}

	if err := r.closeStaleEquivalentEvents(ctx, nodeName, status, healthEventWithStatus.CreatedAt,
		remediationState, healthEventStore); err != nil {
		return ctrl.Result{}, err
	}

	if err := r.endCancellationRemediationSession(ctx, healthEventWithStatus, status, remediationState, node); err != nil {
		return ctrl.Result{}, err
	}

	// A stop closed the event as not remediated, and the end of the session does not change that.
	// Otherwise the MultipleRemediations rule of health-events-analyzer counts the stop.
	if err := r.updateNodeRemediatedStatus(ctx, healthEventStore, eventWithToken, !stopped); err != nil {
		slog.ErrorContext(ctx, "Failed to write completion marker for cancellation event",
			"node", nodeName,
			"error", err)
		tracing.RecordError(span, err)

		return ctrl.Result{}, fmt.Errorf("failed to write completion marker for cancellation event: %w", err)
	}

	if err := safeMarkProcessed(ctx, watcherInstance, eventWithToken.ResumeToken, nodeName); err != nil {
		return ctrl.Result{}, err
	}

	return ctrl.Result{}, nil
}

// readCancellationNodeState reads the live node and its remediation state annotation when
// NodeReader is configured, bypassing the informer cache so a newer quarantine annotation
// written after the cancellation event is never missed.
func (r *FaultRemediationReconciler) readCancellationNodeState(
	ctx context.Context,
	nodeName string,
) (*annotation.RemediationStateAnnotation, *corev1.Node, error) {
	if r.Config.NodeReader == nil {
		return r.annotationManager.GetRemediationState(ctx, nodeName)
	}

	node, err := r.readLiveNode(ctx, nodeName)
	if err != nil {
		return nil, node, err
	}

	return parseRemediationStateFromNode(ctx, node), node, nil
}

func parseRemediationStateFromNode(
	ctx context.Context,
	node *corev1.Node,
) *annotation.RemediationStateAnnotation {
	empty := &annotation.RemediationStateAnnotation{
		EquivalenceGroups: make(map[string]annotation.EquivalenceGroupState),
	}

	if node == nil || node.Annotations == nil {
		return empty
	}

	annotationValue, exists := node.Annotations[annotation.AnnotationKey]
	if !exists || annotationValue == "" {
		return empty
	}

	var state annotation.RemediationStateAnnotation
	if err := json.Unmarshal([]byte(annotationValue), &state); err != nil {
		slog.ErrorContext(ctx, "Failed to unmarshal remediation state annotation",
			"node", node.Name, "error", err)

		return empty
	}

	if state.EquivalenceGroups == nil {
		state.EquivalenceGroups = make(map[string]annotation.EquivalenceGroupState)
	}

	return &state
}

// endCancellationRemediationSession clears only the remediation state belonging to the ended
// quarantine session. If a newer quarantine is already active on the node or the annotation
// already holds CRs created after an UnQuarantined event, the newer session's state and
// nvsentinel-state label are preserved.
func (r *FaultRemediationReconciler) endCancellationRemediationSession(
	ctx context.Context,
	cancelEvent *events.HealthEventDoc,
	status model.Status,
	remediationState *annotation.RemediationStateAnnotation,
	node *corev1.Node,
) error {
	nodeName := cancelEvent.HealthEvent.NodeName
	cancelCreatedAt := cancelEvent.CreatedAt

	newerQuarantineActive, err := hasNewerActiveQuarantine(node, cancelEvent, status)
	if err != nil {
		return fmt.Errorf("failed to check active quarantine for node %s: %w", nodeName, err)
	}

	hasNewerCR := status == model.UnQuarantined &&
		hasRemediationStateAfter(remediationState, cancelCreatedAt)

	if newerQuarantineActive || hasNewerCR {
		slog.InfoContext(ctx, "Newer quarantine session detected while handling cancellation event; "+
			"preserving newer session state and node label",
			"node", nodeName,
			"status", status,
			"newerQuarantineActive", newerQuarantineActive,
			"hasNewerCR", hasNewerCR)

		return r.clearEndedSessionWithNewerActive(ctx, cancelEvent, status, node, newerQuarantineActive)
	}

	return r.endRemediationSession(ctx, nodeName, status == model.UnQuarantined)
}

func (r *FaultRemediationReconciler) clearEndedSessionWithNewerActive(
	ctx context.Context,
	cancelEvent *events.HealthEventDoc,
	status model.Status,
	node *corev1.Node,
	newerQuarantineActive bool,
) error {
	nodeName := cancelEvent.HealthEvent.NodeName
	cancelCreatedAt := cancelEvent.CreatedAt

	if status == model.UnQuarantined && !cancelCreatedAt.IsZero() {
		if r.Config.RemediationClient.GetConfig().MaxRemediationAttempts > 0 {
			return r.annotationManager.KeepAttemptsForValidationBefore(ctx, nodeName, cancelCreatedAt)
		}

		return r.annotationManager.ClearRemediationStateBefore(ctx, nodeName, cancelCreatedAt)
	}

	if status == model.Cancelled && newerQuarantineActive {
		if newerStart := earliestNewerActiveEventTime(node, cancelEvent); !newerStart.IsZero() {
			return r.annotationManager.ClearRemediationStateBefore(ctx, nodeName, newerStart.Add(-time.Nanosecond))
		}
	}

	return nil
}

func hasRemediationStateAfter(
	remediationState *annotation.RemediationStateAnnotation,
	cutoff time.Time,
) bool {
	if remediationState == nil || cutoff.IsZero() {
		return false
	}

	for _, groupState := range remediationState.EquivalenceGroups {
		sessionTime := annotation.EffectiveSessionTime(groupState)
		if !sessionTime.IsZero() && sessionTime.After(cutoff) {
			return true
		}
	}

	return false
}

// hasNewerActiveQuarantine reports whether the live node currently holds an active
// quarantine belonging to a session newer than cancelEvent.
//
// For UnQuarantined, fault-quarantine removes quarantineHealthEvent before writing
// UnQuarantined to the datastore, so any active event on the node is a newer quarantine.
// For Cancelled, fault-quarantine writes Cancelled to the datastore before removing
// quarantineHealthEvent, so an active entry matching cancelEvent (or a placeholder without
// an ID/timestamp) may belong to the cancelled session itself.
func hasNewerActiveQuarantine(
	node *corev1.Node,
	cancelEvent *events.HealthEventDoc,
	status model.Status,
) (bool, error) {
	if node == nil {
		return false, nil
	}

	activeEvents, err := activeQuarantineEvents(node.GetAnnotations())
	if err != nil {
		return false, err
	}

	if len(activeEvents) == 0 {
		return false, nil
	}

	if status == model.UnQuarantined {
		return hasRealActiveEvent(activeEvents), nil
	}

	return hasNewerCancelledActiveEvent(activeEvents, cancelEvent), nil
}

func hasRealActiveEvent(activeEvents []*protos.HealthEvent) bool {
	for _, activeEvent := range activeEvents {
		// Real fault-quarantine entries carry a record Id (or GeneratedTimestamp).
		// Synthetic test placeholders without either do not represent a newer session.
		if activeEvent.Id != "" || activeEvent.GetGeneratedTimestamp() != nil {
			return true
		}
	}

	return false
}

func hasNewerCancelledActiveEvent(
	activeEvents []*protos.HealthEvent,
	cancelEvent *events.HealthEventDoc,
) bool {
	return !earliestNewerActiveEventTimeFromSlice(activeEvents, cancelEvent).IsZero()
}

func earliestNewerActiveEventTime(
	node *corev1.Node,
	cancelEvent *events.HealthEventDoc,
) time.Time {
	if node == nil {
		return time.Time{}
	}

	activeEvents, err := activeQuarantineEvents(node.GetAnnotations())
	if err != nil {
		return time.Time{}
	}

	return earliestNewerActiveEventTimeFromSlice(activeEvents, cancelEvent)
}

func earliestNewerActiveEventTimeFromSlice(
	activeEvents []*protos.HealthEvent,
	cancelEvent *events.HealthEventDoc,
) time.Time {
	var earliest time.Time

	for _, activeEvent := range activeEvents {
		if activeEvent.Id == "" || matchesCancelEventID(activeEvent.Id, cancelEvent) {
			continue
		}

		if activeEventGeneratedAfterCancellation(activeEvent, cancelEvent) {
			ts := activeEvent.GetGeneratedTimestamp().AsTime().UTC()
			if earliest.IsZero() || ts.Before(earliest) {
				earliest = ts
			}
		}
	}

	return earliest
}

func matchesCancelEventID(activeID string, cancelEvent *events.HealthEventDoc) bool {
	if activeID == cancelEvent.ID {
		return true
	}

	return cancelEvent.HealthEvent != nil &&
		cancelEvent.HealthEvent.Id != "" &&
		activeID == cancelEvent.HealthEvent.Id
}

func activeEventGeneratedAfterCancellation(
	activeEvent *protos.HealthEvent,
	cancelEvent *events.HealthEventDoc,
) bool {
	activeTS := activeEvent.GetGeneratedTimestamp()
	if activeTS == nil {
		return false
	}

	if cancelEvent.HealthEvent != nil && cancelEvent.HealthEvent.GetGeneratedTimestamp() != nil {
		return activeTS.AsTime().After(cancelEvent.HealthEvent.GetGeneratedTimestamp().AsTime())
	}

	if !cancelEvent.CreatedAt.IsZero() {
		return activeTS.AsTime().After(cancelEvent.CreatedAt)
	}

	return false
}

// clearFaultRemediationNodeLabel removes terminal or in-progress labels owned by this controller.
// It deliberately leaves quarantine and drain labels alone because those belong to other
// controllers and may represent a newer quarantine session.
func (r *FaultRemediationReconciler) clearFaultRemediationNodeLabel(
	ctx context.Context,
	nodeName string,
) error {
	_, err := r.Config.StateManager.RemoveNVSentinelStateNodeLabelIfMatch(
		ctx,
		nodeName,
		statemanager.RemediatingLabelValue,
		statemanager.RemediationSucceededLabelValue,
		statemanager.RemediationFailedLabelValue,
		statemanager.RemediationStoppedLabelValue,
	)
	if err != nil {
		slog.ErrorContext(ctx, "Failed to clear fault-remediation node label",
			"node", nodeName,
			"error", err)

		return fmt.Errorf("failed to clear fault-remediation label for node %s: %w", nodeName, err)
	}

	return nil
}

// endRemediationSession removes the remediation state of an ended quarantine session from the node, and the state
// label values that fault-remediation owns. After a release (released is true) and with maxRemediationAttempts set,
// the node keeps its attempt counts while post-remediation validation holds it.
func (r *FaultRemediationReconciler) endRemediationSession(
	ctx context.Context,
	nodeName string,
	released bool,
) error {
	span := tracing.SpanFromContext(ctx)

	var err error

	if released && r.Config.RemediationClient.GetConfig().MaxRemediationAttempts > 0 {
		// The node may stay out of service for post-remediation validation.
		err = r.annotationManager.KeepAttemptsForValidation(ctx, nodeName)
	} else {
		err = r.annotationManager.ClearRemediationState(ctx, nodeName)
	}

	if err != nil {
		slog.ErrorContext(ctx, "Failed to clear remediation state for node",
			"node", nodeName,
			"error", err)
		tracing.RecordError(span, err)
		span.SetAttributes(
			attribute.String("fault_remediation.error.type", "clear_remediation_state_error"),
			attribute.String("fault_remediation.error.message", err.Error()),
		)

		return fmt.Errorf("failed to clear remediation state for node: %w", err)
	}

	if err := r.clearFaultRemediationNodeLabel(ctx, nodeName); err != nil {
		tracing.RecordError(span, err)
		span.SetAttributes(
			attribute.String("fault_remediation.error.type", "clear_remediation_label_error"),
			attribute.String("fault_remediation.error.message", err.Error()),
		)

		return err
	}

	return nil
}

func (r *FaultRemediationReconciler) handlePartialRecoveryEvent(
	ctx context.Context,
	nodeName string,
	watcherInstance datastore.ChangeStreamWatcher,
	eventWithToken datastore.EventWithToken,
	healthEventStore datastore.HealthEventStore,
) (ctrl.Result, error) {
	ctx, span := tracing.StartSpan(ctx, "fault_remediation.partial_recovery_event")
	defer span.End()

	remediationState, node, err := r.annotationManager.GetRemediationState(ctx, nodeName)
	if err != nil {
		if apierrors.IsNotFound(err) {
			slog.WarnContext(ctx, "Node no longer exists, marking partial recovery event as terminal", "node", nodeName)

			return r.markEventTerminalAndProcessed(ctx, healthEventStore, eventWithToken, watcherInstance, nodeName, true)
		}

		tracing.RecordError(span, err)
		span.SetAttributes(
			attribute.String("fault_remediation.error.type", "get_remediation_state_error"),
			attribute.String("fault_remediation.error.message", err.Error()),
		)

		return ctrl.Result{}, fmt.Errorf("failed to get remediation state for partial recovery: %w", err)
	}

	// Only remediation outcome labels can be left stale by a partial recovery, so recompute
	// those from the remaining active failures. Non-terminal (remediating) and pre-remediation
	// states are owned by the in-progress flow, so we just finalize the event.
	if isRemediationOutcomeLabel(currentNodeStateLabel(node)) {
		if err := r.reconcilePartialRecoveryLabel(ctx, nodeName, node, remediationState, healthEventStore); err != nil {
			tracing.RecordError(span, err)

			return ctrl.Result{}, err
		}
	}

	if err := r.updateNodeRemediatedStatus(ctx, healthEventStore, eventWithToken, true); err != nil {
		tracing.RecordError(span, err)

		return ctrl.Result{}, fmt.Errorf("failed to write completion marker for partial recovery event: %w", err)
	}

	if err := safeMarkProcessed(ctx, watcherInstance, eventWithToken.ResumeToken, nodeName); err != nil {
		return ctrl.Result{}, err
	}

	return ctrl.Result{}, nil
}

// currentNodeStateLabel returns the nvsentinel-state label value on the node, or "" if absent.
func currentNodeStateLabel(node *corev1.Node) string {
	if node == nil {
		return ""
	}

	return node.Labels[statemanager.NVSentinelStateLabelKey]
}

// isRemediationOutcomeLabel reports whether the label is one fault-remediation writes as the
// outcome of an event: failed, succeeded, or stopped. Each can be invalidated by a partial
// recovery and must be recomputed.
func isRemediationOutcomeLabel(label string) bool {
	return label == string(statemanager.RemediationFailedLabelValue) ||
		label == string(statemanager.RemediationSucceededLabelValue) ||
		label == string(statemanager.RemediationStoppedLabelValue)
}

// reconcilePartialRecoveryLabel recomputes the node state label from the remaining active
// quarantine events and applies it. It is only invoked when the node currently carries a
// remediation outcome label that a recovery, or a stop after a recovery, can leave stale. The
// label is written only if it still has the value read with node, so a label that another
// component wrote or removed since then stays.
func (r *FaultRemediationReconciler) reconcilePartialRecoveryLabel(
	ctx context.Context,
	nodeName string,
	node *corev1.Node,
	remediationState *annotation.RemediationStateAnnotation,
	healthEventStore datastore.HealthEventStore,
) error {
	span := tracing.SpanFromContext(ctx)

	var annotations map[string]string
	if node != nil {
		annotations = node.GetAnnotations()
	}

	targetLabel, shouldUpdate, err := r.recomputePartialRecoveryNodeLabel(
		ctx, nodeName, annotations, remediationState, healthEventStore)
	if err != nil {
		span.SetAttributes(
			attribute.String("fault_remediation.error.type", "partial_recovery_recompute_error"),
			attribute.String("fault_remediation.error.message", err.Error()),
		)

		return fmt.Errorf("failed to recompute partial recovery label for node %s: %w", nodeName, err)
	}

	if !shouldUpdate {
		return nil
	}

	nodeModified, err := r.Config.StateManager.UpdateNVSentinelStateNodeLabelIfMatch(ctx, nodeName, targetLabel,
		statemanager.NVSentinelStateLabelValue(currentNodeStateLabel(node)))
	if err != nil {
		slog.WarnContext(ctx, "Partial recovery label recompute reported an error",
			"node", nodeName,
			"targetLabel", targetLabel,
			"nodeModified", nodeModified,
			"error", err)

		if !nodeModified {
			span.SetAttributes(
				attribute.String("fault_remediation.error.type", "partial_recovery_label_update_error"),
				attribute.String("fault_remediation.error.message", err.Error()),
			)

			return fmt.Errorf("failed to update partial recovery label: %w", err)
		}
	}

	return nil
}

func (r *FaultRemediationReconciler) recomputePartialRecoveryNodeLabel(
	ctx context.Context,
	nodeName string,
	annotations map[string]string,
	remediationState *annotation.RemediationStateAnnotation,
	healthEventStore datastore.HealthEventStore,
) (statemanager.NVSentinelStateLabelValue, bool, error) {
	activeEvents, err := activeQuarantineEvents(annotations)
	if err != nil {
		return "", false, err
	}

	if len(activeEvents) == 0 {
		return "", false, nil
	}

	sawRemediationSuccess := false
	stoppedEvents := 0

	for _, activeEvent := range activeEvents {
		failed, err := r.activeEventForcesRemediationFailed(
			ctx, nodeName, activeEvent, remediationState, healthEventStore, &sawRemediationSuccess, &stoppedEvents)
		if err != nil {
			return "", false, err
		}

		if failed {
			return statemanager.RemediationFailedLabelValue, true, nil
		}
	}

	if sawRemediationSuccess {
		return statemanager.RemediationSucceededLabelValue, true, nil
	}

	if stoppedEvents == len(activeEvents) {
		return statemanager.RemediationStoppedLabelValue, true, nil
	}

	// A remaining failure is supported but has no remediation outcome yet and no maintenance CR
	// covering it, so it has not been skipped and the normal remediation flow will create a CR and
	// set the correct label. Leave the current label untouched.
	return "", false, nil
}

// activeEventForcesRemediationFailed reports whether a still-active quarantine event requires the
// terminal remediation-failed label: either its action is unsupported, or its remediation was
// recorded as failed. Otherwise it records, via sawRemediationSuccess, whether the event has been
// remediated, and via stoppedEvents, whether a rule set stopped it.
//
// A stopped event is neither failed nor remediated. It is checked first, because a stop closes
// the event with FaultRemediated=false, and a stop can apply to an unsupported action.
//
// Success is taken from the event's own FaultRemediated=true status when present. When it is nil,
// the event may still be waiting behind an equivalent maintenance CR (handleExistingCRInProgress
// requeues the event without writing FaultRemediated until the CR reaches a terminal state, so the
// flag can stay nil). In that case we consult the actual covering-CR status: an in-progress or
// succeeded CR means the node is being/has been remediated, matching the normal flow that sets
// remediation-succeeded on CR creation.
func (r *FaultRemediationReconciler) activeEventForcesRemediationFailed(
	ctx context.Context,
	nodeName string,
	activeEvent *protos.HealthEvent,
	remediationState *annotation.RemediationStateAnnotation,
	healthEventStore datastore.HealthEventStore,
	sawRemediationSuccess *bool,
	stoppedEvents *int,
) (bool, error) {
	status, err := findHealthEventStatusByID(ctx, healthEventStore, nodeName, activeEvent.Id)
	if err != nil {
		return false, fmt.Errorf("failed to evaluate active event %s: %w", activeEvent.Id, err)
	}

	if stoppedByRuleSet(status) {
		*stoppedEvents++

		return false, nil
	}

	if ladderEnded(remediationState, activeEvent) {
		return true, nil
	}

	groupConfig, supported := r.partialRecoveryGroupConfig(activeEvent,
		events.SelectedAction(activeEvent, recordedAction(status)))
	if !supported {
		return true, nil
	}

	if status != nil && status.FaultRemediated != nil {
		if !*status.FaultRemediated {
			return true, nil
		}

		*sawRemediationSuccess = true

		return false, nil
	}

	covered, err := r.coveredByActiveRemediationCR(ctx, groupConfig, remediationState)
	if err != nil {
		return false, fmt.Errorf("failed to evaluate active event %s: %w", activeEvent.Id, err)
	}

	if covered {
		*sawRemediationSuccess = true
	}

	return false, nil
}

// ladderEnded reports whether the escalation ladder of the fault of the event ended, so the fault stays
// remediation-failed although its first health event was remediated.
func ladderEnded(remediationState *annotation.RemediationStateAnnotation, he *protos.HealthEvent) bool {
	return remediationState != nil && remediationState.Escalations[escalation.Key(he)].Ended
}

// recordedAction returns the action of the recorded remediation decision of the event, or "" for none.
func recordedAction(status *datastore.HealthEventStatus) string {
	if status == nil || status.RemediationDecision == nil {
		return ""
	}

	return status.RemediationDecision.Action
}

// stoppedByRuleSet reports whether the recorded remediation decision of the event is a stop.
func stoppedByRuleSet(status *datastore.HealthEventStatus) bool {
	return status != nil && status.RemediationDecision != nil && status.RemediationDecision.Stopped
}

// partialRecoveryGroupConfig returns the remediation group config of actionName and whether the action
// is supported. A nil config with a non-NONE action means the action is unsupported. An event
// without its scoped entity is supported with a nil config: handleRemediationEvent retries it
// rather than failing it, so it must not force the remediation-failed label either.
func (r *FaultRemediationReconciler) partialRecoveryGroupConfig(
	healthEvent *protos.HealthEvent,
	actionName string,
) (*common.EquivalenceGroupConfig, bool) {
	groupConfig, lookupErr := common.GetGroupConfigForAction(
		r.Config.RemediationClient.GetConfig().RemediationActions, actionName, healthEvent)
	if errors.Is(lookupErr, eventutil.ErrNoImpactedEntity) {
		return nil, true
	}

	if lookupErr != nil || unsupportedRemediationAction(healthEvent, groupConfig) {
		return nil, false
	}

	return groupConfig, true
}

// coveredByActiveRemediationCR reports whether an equivalent maintenance CR that is in progress or
// succeeded covers the event's remediation group. It reads the live CR status (not just annotation
// membership), so a recorded CR that has since failed or been deleted does not count as coverage. A CR that cannot
// be read returns an error, so the label is not recomputed from an unknown state.
func (r *FaultRemediationReconciler) coveredByActiveRemediationCR(
	ctx context.Context,
	groupConfig *common.EquivalenceGroupConfig,
	remediationState *annotation.RemediationStateAnnotation,
) (bool, error) {
	if groupConfig == nil || remediationState == nil {
		return false, nil
	}

	statusChecker := r.Config.RemediationClient.GetStatusChecker()
	if statusChecker == nil {
		return false, nil
	}

	// The groups come from a map, so a CR that confirms coverage wins over an unreadable one regardless of order.
	var firstErr error

	for group, groupState := range common.FilterEquivalenceGroupStates(groupConfig, remediationState) {
		state, err := statusChecker.GetCRState(ctx, groupState.ActionName, groupState.MaintenanceCR, group)
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}

			continue
		}

		if state == crstatus.CRStateInProgress || state == crstatus.CRStateSucceeded {
			return true, nil
		}
	}

	return false, firstErr
}

func activeQuarantineEvents(annotations map[string]string) ([]*protos.HealthEvent, error) {
	if annotations == nil {
		return nil, nil
	}

	annotationValue := annotations[fqcommon.QuarantineHealthEventAnnotationKey]
	if annotationValue == "" {
		return nil, nil
	}

	healthEventsMap := fqannotation.NewHealthEventsAnnotationMap()
	if err := json.Unmarshal([]byte(annotationValue), healthEventsMap); err != nil {
		var singleEvent protos.HealthEvent
		if err2 := json.Unmarshal([]byte(annotationValue), &singleEvent); err2 != nil {
			return nil, fmt.Errorf("failed to parse quarantine annotation: %w", err)
		}

		return []*protos.HealthEvent{&singleEvent}, nil
	}

	seen := make(map[string]struct{}, len(healthEventsMap.Events))
	activeEvents := make([]*protos.HealthEvent, 0, len(healthEventsMap.Events))

	for key, event := range healthEventsMap.Events {
		if event == nil {
			continue
		}

		dedupeKey := event.Id
		if dedupeKey == "" {
			dedupeKey = fmt.Sprintf("%s/%s/%s/%s/%s/%d",
				key.Agent, key.ComponentClass, key.CheckName, key.EntityType, key.EntityValue, key.Version)
		}

		if _, ok := seen[dedupeKey]; ok {
			continue
		}

		seen[dedupeKey] = struct{}{}

		activeEvents = append(activeEvents, event)
	}

	return activeEvents, nil
}

// activeQuarantineContainsEvent reports whether the incoming event belongs to the current
// quarantine session. fault-quarantine writes the event's record key as the id of its annotation
// entry, so an entry with the event's recordID is that event, whatever id its producer set. An
// entry with the same id as the incoming event matches as well. An event without an ID, as the
// health monitors send, matches by fault-quarantine's event key. So does an event whose producer
// set an ID, when the entry has no ID or the event was generated at or after the listed event:
// fault-quarantine lists only the first event of a key, and a repeat report of that key belongs to
// the same quarantine, while an event of an earlier quarantine was generated before the event that
// the current quarantine lists.
func activeQuarantineContainsEvent(
	annotations map[string]string,
	incomingEvent *protos.HealthEvent,
	recordID string,
) (bool, error) {
	activeEvents, err := activeQuarantineEvents(annotations)
	if err != nil {
		return false, err
	}

	for _, activeEvent := range activeEvents {
		if recordID != "" && activeEvent.Id == recordID {
			return true, nil
		}

		if activeEvent.Id != "" && incomingEvent.Id != "" {
			if activeEvent.Id == incomingEvent.Id {
				return true, nil
			}

			if !generatedAtOrAfter(incomingEvent, activeEvent) {
				continue
			}
		}

		activeEventMap := fqannotation.NewHealthEventsAnnotationMap()
		activeEventMap.AddOrUpdateEvent(activeEvent)

		if _, matches := activeEventMap.GetEvent(incomingEvent); matches {
			return true, nil
		}
	}

	return false, nil
}

// generatedAtOrAfter reports whether both events carry a generation time and the incoming event
// was generated at or after the listed one.
func generatedAtOrAfter(incomingEvent, activeEvent *protos.HealthEvent) bool {
	incoming := incomingEvent.GetGeneratedTimestamp()
	active := activeEvent.GetGeneratedTimestamp()

	if incoming == nil || active == nil {
		return false
	}

	return !incoming.AsTime().Before(active.AsTime())
}

// unsupportedRemediationAction reports whether an active event needs remediation but has no
// configured action. A nil groupConfig alone is ambiguous: GetGroupConfigForEvent also returns
// nil for RecommendedAction_NONE, which means "no remediation needed" rather than "unsupported".
// The NONE guard keeps those events from being misclassified as failures.
func unsupportedRemediationAction(
	healthEvent *protos.HealthEvent,
	groupConfig *common.EquivalenceGroupConfig,
) bool {
	return model.GetEffectiveAction(healthEvent) != protos.RecommendedAction_NONE && groupConfig == nil
}

func isPartialRecoveryRemediationEvent(healthEventWithStatus model.HealthEventWithStatus) bool {
	if healthEventWithStatus.HealthEvent == nil || healthEventWithStatus.HealthEventStatus == nil {
		return false
	}

	status := healthEventWithStatus.HealthEventStatus.NodeQuarantined

	// A healthy event that leaves the node quarantined is a partial recovery: the recovered
	// failure cleared while other active failures keep the node quarantined. IsHealthy is the
	// discriminator from a normal (unhealthy) remediation event — a healthy event never needs
	// remediation regardless of its RecommendedAction, so we do not gate on the action.
	return healthEventWithStatus.HealthEvent.IsHealthy &&
		(status == string(model.Quarantined) || status == string(model.AlreadyQuarantined))
}

func findHealthEventStatusByID(
	ctx context.Context,
	healthEventStore datastore.HealthEventStore,
	nodeName string,
	eventID string,
) (*datastore.HealthEventStatus, error) {
	if healthEventStore == nil || eventID == "" {
		return nil, nil
	}

	q := query.New().Build(query.Eq("_id", eventID))

	events, err := healthEventStore.FindHealthEventsByQuery(ctx, q)
	if err != nil {
		return nil, fmt.Errorf("failed to query active health event %s for node %s: %w", eventID, nodeName, err)
	}

	if len(events) == 0 {
		return nil, nil
	}

	if len(events) > 1 {
		return nil, fmt.Errorf("unexpected number of events for node %s and event ID %s: %d",
			nodeName, eventID, len(events))
	}

	return &events[0].HealthEventStatus, nil
}

// eventResolvedInStore reports whether the event no longer needs remediation according to
// its current datastore record:
//   - faultremediated=true: the event was remediated elsewhere.
//   - The record's quarantine status is UnQuarantined/Cancelled: the session ended and the
//     cancellation flow owns the event's terminal status.
//   - faultremediated=false while the event is no longer part of the node's live quarantine
//     annotation: a durable terminal record written by cancellation cleanup
//     (closeStaleEquivalentEvents). With a still-active quarantine, false only means the
//     last remediation attempt failed and the event must remain retryable.
//
// A missing record is treated as unresolved so the normal flow decides what to do with it.
func (r *FaultRemediationReconciler) eventResolvedInStore(
	ctx context.Context,
	healthEventStore datastore.HealthEventStore,
	healthEvent *protos.HealthEvent,
	eventID string,
) (bool, error) {
	status, err := findHealthEventStatusByID(ctx, healthEventStore, healthEvent.NodeName, eventID)
	if err != nil {
		return false, err
	}

	if status == nil {
		return false, nil
	}

	if status.FaultRemediated != nil && *status.FaultRemediated {
		return true, nil
	}

	if status.NodeQuarantined != nil {
		quarantined := string(*status.NodeQuarantined)
		if quarantined == string(model.UnQuarantined) || quarantined == string(model.Cancelled) {
			return true, nil
		}
	}

	if status.FaultRemediated != nil {
		activeQuarantine, err := r.nodeHasActiveQuarantine(ctx, healthEvent, eventID)
		if err != nil {
			return false, fmt.Errorf("%w: %w", errQuarantineStateCheck, err)
		}

		return !activeQuarantine, nil
	}

	return false, nil
}

// errQuarantineStateCheck marks a failed read of the node's live quarantine, so callers can
// count it as quarantine_state_check_error.
var errQuarantineStateCheck = errors.New("quarantine state check failed")

// handleGroupConfigError handles an event whose equivalence group cannot be built, which happens
// when it has no entity of its scoped type. A finished event needs no entity. Retrying it would
// never stop, so apply the checks that do not depend on the group before retrying the event.
func (r *FaultRemediationReconciler) handleGroupConfigError(
	ctx context.Context,
	groupErr error,
	healthEventWithStatus *events.HealthEventDoc,
	eventWithToken datastore.EventWithToken,
	watcherInstance datastore.ChangeStreamWatcher,
	healthEventStore datastore.HealthEventStore,
) (ctrl.Result, error) {
	nodeName := healthEventWithStatus.HealthEvent.NodeName

	if res, err, done := r.trySkipFinishedEvent(ctx, healthEventWithStatus, eventWithToken, watcherInstance,
		healthEventStore, nodeName); done {
		return res, err
	}

	metrics.ProcessingErrors.WithLabelValues("impacted_entity_selection_error", nodeName).Inc()
	slog.ErrorContext(ctx, "Error selecting impacted entity for remediation, retrying event",
		"error", groupErr, "event", healthEventWithStatus.ID, "node", nodeName)
	tracing.RecordError(tracing.SpanFromContext(ctx), groupErr)

	return ctrl.Result{}, fmt.Errorf("getting group config for event %s: %w", healthEventWithStatus.ID, groupErr)
}

// handleRemediationEvent processes remediation for quarantined nodes
func (r *FaultRemediationReconciler) handleRemediationEvent(
	ctx context.Context,
	healthEventWithStatus *events.HealthEventDoc,
	eventWithToken datastore.EventWithToken,
	watcherInstance datastore.ChangeStreamWatcher,
	healthEventStore datastore.HealthEventStore,
) (ctrl.Result, error) {
	ctx, span := tracing.StartSpan(ctx, "fault_remediation.handle_remediation_event")
	defer span.End()

	ctx = annotation.WithSessionTime(ctx, healthEventWithStatus.CreatedAt)

	healthEvent := healthEventWithStatus.HealthEvent
	nodeName := healthEvent.NodeName

	if isPartialRecoveryRemediationEvent(healthEventWithStatus.HealthEventWithStatus) {
		return r.handleRecoveredFault(ctx, healthEventWithStatus, watcherInstance, eventWithToken, healthEventStore)
	}

	res, err, done := r.trySkipNoRemediationNeeded(ctx, healthEventWithStatus, eventWithToken, watcherInstance,
		nodeName)
	if done {
		span.SetAttributes(
			attribute.String("fault_remediation.status", "skipped"),
		)

		return res, err
	}

	res, err, done = r.trySkipResolvedOrStop(ctx, healthEventWithStatus, eventWithToken, watcherInstance,
		healthEventStore)
	if done {
		return res, err
	}

	// The checks above do not read the event's action. Everything below reads the selected action, starting with
	// the equivalence group.
	groupConfig, res, err, done := r.groupConfigOrSkip(ctx, healthEventWithStatus, eventWithToken, watcherInstance,
		healthEventStore, nodeName)
	if done {
		return res, err
	}

	// A partial drain evicted only the pods of one device. Do not run an action that stops other pods.
	res, err, done = r.tryRejectUncoveredEvent(ctx, span, healthEventWithStatus, groupConfig, eventWithToken,
		watcherInstance, healthEventStore)
	if done {
		return res, err
	}

	if err := r.recordRemediationDecision(ctx, healthEventStore, eventWithToken, healthEventWithStatus); err != nil {
		metrics.ProcessingErrors.WithLabelValues("record_decision_error", nodeName).Inc()
		slog.ErrorContext(ctx, "Error recording remediation decision", "node", nodeName, "error", err)
		tracing.RecordError(span, err)
		span.SetAttributes(
			attribute.String("fault_remediation.error.type", "record_decision_error"),
			attribute.String("fault_remediation.error.message", err.Error()),
		)

		return ctrl.Result{}, err
	}

	res, err, done = r.tryStopBeforeRemediation(ctx, span, healthEventWithStatus, groupConfig, eventWithToken,
		watcherInstance, healthEventStore, nodeName)
	if done {
		return res, err
	}

	ctx = annotation.WithSessionTime(ctx,
		r.activeQuarantineSessionTime(ctx, nodeName, healthEventWithStatus.CreatedAt))

	result, err := r.runLogCollectorAndRemediate(ctx, healthEvent, healthEventWithStatus, eventWithToken,
		watcherInstance, healthEventStore, groupConfig, nodeName)
	if err != nil {
		return ctrl.Result{}, err
	}

	if !result.IsZero() {
		return result, nil
	}

	metrics.EventsProcessed.WithLabelValues(metrics.CRStatusCreated, nodeName).Inc()

	return r.markProcessedOrError(ctx, watcherInstance, eventWithToken, nodeName)
}

// trySkipResolvedOrStop returns (result, err, true) when the datastore already resolved the event,
// or when a stop rule set decides it. Neither check reads the event's action.
//
// The event carries the status snapshot captured by the change stream (or cold start). By the time
// it is acted on — especially after waiting in the workqueue behind an in-progress CR — another
// actor may have closed it: a cancellation closes covered events via closeStaleEquivalentEvents, or
// the quarantine session may have ended. The current status is read again first, so a stale
// snapshot cannot start a remediation, or record a stop, for a session that is already over.
//
// The rule sets then decide before anything reads the action, so a stop also applies to an action
// that has no remediation configuration.
func (r *FaultRemediationReconciler) trySkipResolvedOrStop(
	ctx context.Context,
	healthEventWithStatus *events.HealthEventDoc,
	eventWithToken datastore.EventWithToken,
	watcherInstance datastore.ChangeStreamWatcher,
	healthEventStore datastore.HealthEventStore,
) (ctrl.Result, error, bool) {
	if res, err, done := r.trySkipResolvedEvent(ctx, healthEventStore, eventWithToken, watcherInstance,
		healthEventWithStatus.HealthEvent, healthEventWithStatus.ID); done {
		return res, err, true
	}

	return r.tryStopRemediation(ctx, healthEventWithStatus, eventWithToken, watcherInstance, healthEventStore)
}

// tryHandleExistingCR checks the current CR status and returns (nil, result, err, true) when the
// event is terminal (node gone), errored, or already covered by an existing CR; otherwise it
// returns (finishedGroups, zero, nil, false) to signal that a new remediation should proceed.
// It changes nothing on the node: finishedGroups lists the groups whose finished CR the new
// remediation replaces, and the caller removes them once the event goes on to remediation.
func (r *FaultRemediationReconciler) tryHandleExistingCR(
	ctx context.Context,
	span oteltrace.Span,
	healthEventWithStatus *events.HealthEventDoc,
	groupConfig *common.EquivalenceGroupConfig,
	eventWithToken datastore.EventWithToken,
	watcherInstance datastore.ChangeStreamWatcher,
	healthEventStore datastore.HealthEventStore,
	nodeName string,
) ([]string, ctrl.Result, error, bool) {
	decision, finishedGroups, err := r.evaluateExistingCRStatus(ctx, healthEventWithStatus.HealthEvent,
		healthEventWithStatus.CreatedAt, groupConfig)
	if err != nil {
		if apierrors.IsNotFound(err) {
			slog.WarnContext(ctx, "Node no longer exists, marking remediation event as stale", "node", nodeName)

			res, err := r.markEventTerminalAndProcessed(ctx, healthEventStore, eventWithToken, watcherInstance, nodeName, false)

			return nil, res, err, true
		}

		return nil, ctrl.Result{}, recordCRStatusCheckError(ctx, span, nodeName, err), true
	}

	if !decision.shouldCreate {
		res, err := r.handleEventCoveredByExistingCR(ctx, decision, eventWithToken, watcherInstance, healthEventStore,
			nodeName)

		return nil, res, err, true
	}

	return finishedGroups, ctrl.Result{}, nil, false
}

// recordCRStatusCheckError logs and counts a failed check of the existing CRs, and returns the error to retry the
// event with.
func recordCRStatusCheckError(ctx context.Context, span oteltrace.Span, nodeName string, err error) error {
	metrics.ProcessingErrors.WithLabelValues("cr_status_check_error", nodeName).Inc()
	slog.ErrorContext(ctx, "Error checking existing CR status", "node", nodeName, "error", err)

	span.SetAttributes(
		attribute.String("fault_remediation.error.type", "cr_status_check_error"),
		attribute.String("fault_remediation.error.message", err.Error()),
	)
	tracing.RecordError(span, err)

	return fmt.Errorf("error checking existing CR status: %w", err)
}

// groupConfigForEvent returns the equivalence group of the event's action. It returns nil when
// the action has no remediation configuration, or when the group cannot be computed, and
// trySkipUnsupportedAction then labels the node remediation-failed. An event without an entity
// of its scoped type is not unsupported: it returns eventutil.ErrNoImpactedEntity, and the
// caller retries the event unless it has finished.
func (r *FaultRemediationReconciler) groupConfigForEvent(ctx context.Context,
	healthEventWithStatus *events.HealthEventDoc,
) (*common.EquivalenceGroupConfig, error) {
	groupConfig, err := common.GetGroupConfigForAction(r.Config.RemediationClient.GetConfig().RemediationActions,
		healthEventWithStatus.ActionName(), healthEventWithStatus.HealthEvent)
	if errors.Is(err, eventutil.ErrNoImpactedEntity) {
		return nil, err
	}

	if err != nil {
		slog.ErrorContext(ctx, "Got an error getting group config for event, skipping event and failing remediation",
			"error", err, "event", healthEventWithStatus.ID)
	}

	return groupConfig, nil
}

// groupConfigOrSkip selects the event's action (see selectAction) and returns its equivalence group. It returns
// (nil, result, err, true) when the event goes no further: its escalation ladder finished it, it has no entity of its
// scoped type, so handleGroupConfigError acknowledges or retries it, or its action is unsupported and
// trySkipUnsupportedAction skips it.
func (r *FaultRemediationReconciler) groupConfigOrSkip(
	ctx context.Context,
	healthEventWithStatus *events.HealthEventDoc,
	eventWithToken datastore.EventWithToken,
	watcherInstance datastore.ChangeStreamWatcher,
	healthEventStore datastore.HealthEventStore,
	nodeName string,
) (*common.EquivalenceGroupConfig, ctrl.Result, error, bool) {
	if res, err, done := r.selectAction(ctx, ladderEvent{doc: healthEventWithStatus, eventWithToken: eventWithToken,
		watcher: watcherInstance, store: healthEventStore}); done {
		return nil, res, err, true
	}

	groupConfig, err := r.groupConfigForEvent(ctx, healthEventWithStatus)
	if err != nil {
		res, err := r.handleGroupConfigError(ctx, err, healthEventWithStatus, eventWithToken, watcherInstance,
			healthEventStore)

		return nil, res, err, true
	}

	res, err, done := r.trySkipUnsupportedAction(ctx, healthEventWithStatus, groupConfig, eventWithToken,
		watcherInstance, healthEventStore, nodeName)
	if done {
		tracing.SpanFromContext(ctx).SetAttributes(
			attribute.String("fault_remediation.status", "skipped"),
		)

		return nil, res, err, true
	}

	return groupConfig, ctrl.Result{}, nil, false
}

// trySkipNoRemediationNeeded marks the event processed when it needs no remediation. It returns
// (result, err, true) when the event is skipped; otherwise (zero, nil, false).
func (r *FaultRemediationReconciler) trySkipNoRemediationNeeded(
	ctx context.Context,
	healthEventWithStatus *events.HealthEventDoc,
	eventWithToken datastore.EventWithToken,
	watcherInstance datastore.ChangeStreamWatcher,
	nodeName string,
) (ctrl.Result, error, bool) {
	if !noRemediationNeeded(ctx, healthEventWithStatus.HealthEventWithStatus) {
		return ctrl.Result{}, nil, false
	}

	ctx, skipSpan := tracing.StartSpan(ctx, "fault_remediation.skip_event")
	defer skipSpan.End()

	if err := safeMarkProcessed(ctx, watcherInstance, eventWithToken.ResumeToken, nodeName); err != nil {
		return ctrl.Result{}, err, true
	}

	return ctrl.Result{}, nil, true
}

// trySkipUnsupportedAction skips the event when groupConfig is nil, because its action has no
// remediation configuration. It marks the event not remediated and processed. It returns
// (result, err, true) when the event is skipped; otherwise (zero, nil, false).
func (r *FaultRemediationReconciler) trySkipUnsupportedAction(
	ctx context.Context,
	healthEventWithStatus *events.HealthEventDoc,
	groupConfig *common.EquivalenceGroupConfig,
	eventWithToken datastore.EventWithToken,
	watcherInstance datastore.ChangeStreamWatcher,
	healthEventStore datastore.HealthEventStore,
	nodeName string,
) (ctrl.Result, error, bool) {
	if groupConfig != nil {
		return ctrl.Result{}, nil, false
	}

	if err := r.handleUnsupportedAction(ctx, healthEventWithStatus.HealthEventWithStatus,
		healthEventWithStatus.ID, healthEventWithStatus.ActionName()); err != nil {
		return ctrl.Result{}, err, true
	}

	ctx, skipSpan := tracing.StartSpan(ctx, "fault_remediation.skip_event")
	defer skipSpan.End()

	if err := r.updateNodeRemediatedStatus(ctx, healthEventStore, eventWithToken, false); err != nil {
		return ctrl.Result{}, err, true
	}

	if err := safeMarkProcessed(ctx, watcherInstance, eventWithToken.ResumeToken, nodeName); err != nil {
		return ctrl.Result{}, err, true
	}

	return ctrl.Result{}, nil, true
}

// trySkipResolvedEvent returns (result, err, true) when the event's current datastore
// record shows it no longer needs remediation; otherwise (zero, nil, false).
func (r *FaultRemediationReconciler) trySkipResolvedEvent(
	ctx context.Context,
	healthEventStore datastore.HealthEventStore,
	eventWithToken datastore.EventWithToken,
	watcherInstance datastore.ChangeStreamWatcher,
	healthEvent *protos.HealthEvent,
	eventID string,
) (ctrl.Result, error, bool) {
	span := tracing.SpanFromContext(ctx)
	nodeName := healthEvent.NodeName

	resolved, err := r.eventResolvedInStore(ctx, healthEventStore, healthEvent, eventID)
	if err != nil {
		// A failed read of the live quarantine is counted like the same failure elsewhere.
		errorType := "status_recheck_error"
		if errors.Is(err, errQuarantineStateCheck) {
			errorType = "quarantine_state_check_error"
		}

		metrics.ProcessingErrors.WithLabelValues(errorType, nodeName).Inc()
		slog.ErrorContext(ctx, "Error re-reading event status", "node", nodeName, "error", err)

		span.SetAttributes(
			attribute.String("fault_remediation.error.type", errorType),
			attribute.String("fault_remediation.error.message", err.Error()),
		)
		tracing.RecordError(span, err)

		return ctrl.Result{}, fmt.Errorf("error re-reading event status: %w", err), true
	}

	if !resolved {
		return ctrl.Result{}, nil, false
	}

	slog.InfoContext(ctx, "Event already resolved in the datastore, skipping",
		"node", nodeName,
		"eventID", eventID)

	span.SetAttributes(
		attribute.String("fault_remediation.skip_reason", "resolved_in_datastore"),
	)

	metrics.EventsProcessed.WithLabelValues(metrics.CRStatusSkipped, nodeName).Inc()

	result, err := r.markProcessedOrError(ctx, watcherInstance, eventWithToken, nodeName)

	return result, err, true
}

// tryStopBeforeRemediation returns (result, err, true) when a CR of the event's equivalence group already holds or
// closes the event, or when the live quarantine of the node no longer holds it. See tryHandleExistingCR and
// tryCloseEventOutsideQuarantine.
func (r *FaultRemediationReconciler) tryStopBeforeRemediation(
	ctx context.Context,
	span oteltrace.Span,
	healthEventWithStatus *events.HealthEventDoc,
	groupConfig *common.EquivalenceGroupConfig,
	eventWithToken datastore.EventWithToken,
	watcherInstance datastore.ChangeStreamWatcher,
	healthEventStore datastore.HealthEventStore,
	nodeName string,
) (ctrl.Result, error, bool) {
	finishedGroups, res, err, done := r.tryHandleExistingCR(ctx, span, healthEventWithStatus, groupConfig,
		eventWithToken, watcherInstance, healthEventStore, nodeName)
	if done {
		return res, err, true
	}

	if res, err, done := r.tryCloseEventOutsideQuarantine(ctx, healthEventWithStatus, eventWithToken,
		watcherInstance, healthEventStore); done {
		return res, err, true
	}

	// The finished CRs stop covering their events only now that this event goes on to remediation. An event closed
	// above leaves them in place for the events that the quarantine still holds.
	if err := r.removeFinishedCRGroups(ctx, nodeName, finishedGroups); err != nil {
		return ctrl.Result{}, recordCRStatusCheckError(ctx, span, nodeName, err), true
	}

	return ctrl.Result{}, nil, false
}

// tryCloseEventOutsideQuarantine closes the event without remediation, and returns (result, err, true), when the
// live quarantine of the node no longer holds it. The state label does not show this: after the quarantine of the
// event ended, a later quarantine of the node can already read drain-succeeded, and eventResolvedInStore checks the
// live quarantine only after a failed attempt. The check runs on every pass that would go on to remediate, after an
// existing CR had its say and before the event gets a log collector Job, an attempt or a CR. Otherwise it returns
// (zero, nil, false).
func (r *FaultRemediationReconciler) tryCloseEventOutsideQuarantine(
	ctx context.Context,
	healthEventWithStatus *events.HealthEventDoc,
	eventWithToken datastore.EventWithToken,
	watcherInstance datastore.ChangeStreamWatcher,
	healthEventStore datastore.HealthEventStore,
) (ctrl.Result, error, bool) {
	span := tracing.SpanFromContext(ctx)
	nodeName := healthEventWithStatus.HealthEvent.GetNodeName()

	active, err := r.nodeHasActiveQuarantine(ctx, healthEventWithStatus.HealthEvent, healthEventWithStatus.ID)
	if err != nil {
		metrics.ProcessingErrors.WithLabelValues("quarantine_state_check_error", nodeName).Inc()
		tracing.RecordError(span, err)
		span.SetAttributes(
			attribute.String("fault_remediation.error.type", "quarantine_state_check_error"),
			attribute.String("fault_remediation.error.message", err.Error()),
		)

		return ctrl.Result{}, fmt.Errorf("failed to check the quarantine of node %s: %w", nodeName, err), true
	}

	if active {
		return ctrl.Result{}, nil, false
	}

	slog.InfoContext(ctx, "Quarantine no longer holds the event, closing it without remediation",
		"node", nodeName, "event", healthEventWithStatus.ID)
	span.SetAttributes(attribute.String("fault_remediation.skip_reason", "outside_live_quarantine"))

	res, err := r.markEventTerminalAndProcessed(ctx, healthEventStore, eventWithToken, watcherInstance, nodeName, false)

	return res, err, true
}

// tryStopAtMaxAttempts records one remediation attempt for the equivalence group and returns
// (result, err, true) when the group has spent its attempt budget, so no CR is created.
//
// The attempt is recorded before the CR is created on purpose: an attempt that never produces
// a CR (missing CRD, RBAC denial, rejecting webhook) still consumes budget and cannot loop.
// The counter survives a failed CR because RemoveGroupsFromState keeps it, and is cleared when
// the node returns to service.
func (r *FaultRemediationReconciler) tryStopAtMaxAttempts(
	ctx context.Context,
	nodeName string,
	effectiveEquivalenceGroup string,
	maxAttempts int,
	eventWithToken datastore.EventWithToken,
	watcherInstance datastore.ChangeStreamWatcher,
	healthEventStore datastore.HealthEventStore,
) (ctrl.Result, error, bool) {
	attemptCount, err := r.annotationManager.RecordRemediationAttempt(ctx, nodeName, effectiveEquivalenceGroup)
	if err != nil {
		if apierrors.IsNotFound(err) {
			// The node is gone; finalize the event rather than remediating a node that
			// no longer exists, mirroring the node-deleted path in tryHandleExistingCR.
			slog.WarnContext(ctx, "Node no longer exists, marking remediation event as stale", "node", nodeName)

			res, err := r.markEventTerminalAndProcessed(ctx, healthEventStore, eventWithToken, watcherInstance,
				nodeName, false)

			return res, err, true
		}

		slog.ErrorContext(ctx, "Failed to record remediation attempt",
			"node", nodeName,
			"group", effectiveEquivalenceGroup,
			"error", err)

		return ctrl.Result{}, fmt.Errorf("failed to record remediation attempt: %w", err), true
	}

	if attemptCount <= maxAttempts {
		return ctrl.Result{}, nil, false
	}

	res, err := r.giveUpAtMaxAttempts(ctx, nodeName, effectiveEquivalenceGroup, attemptCount, maxAttempts,
		eventWithToken, watcherInstance, healthEventStore)

	return res, err, true
}

// tryStopIfAlreadyCapped returns (result, err, true) when the equivalence group spent its attempt
// budget before this event arrived. It reads the counter without recording an attempt, so the
// caller can give up before launching a log collector: a capped event never reaches
// performRemediation, so collecting logs for it only adds one Job per event for as long as the
// fault keeps firing.
//
// A failed read falls through (false) rather than failing the event: tryStopAtMaxAttempts records
// the attempt after log collection and enforces the cap on its own, so the worst case is the
// collector run this check exists to avoid.
func (r *FaultRemediationReconciler) tryStopIfAlreadyCapped(
	ctx context.Context,
	nodeName string,
	effectiveEquivalenceGroup string,
	maxAttempts int,
	eventWithToken datastore.EventWithToken,
	watcherInstance datastore.ChangeStreamWatcher,
	healthEventStore datastore.HealthEventStore,
) (ctrl.Result, error, bool) {
	state, err := r.annotationManager.PrepareRemediationAttempt(ctx, nodeName)
	if err != nil {
		slog.WarnContext(ctx, "Failed to read remediation state before log collection; "+
			"the attempt cap is still enforced after collection",
			"node", nodeName,
			"group", effectiveEquivalenceGroup,
			"error", err)

		return ctrl.Result{}, nil, false
	}

	attemptCount := state.EquivalenceGroups[effectiveEquivalenceGroup].AttemptCount
	if attemptCount < maxAttempts {
		return ctrl.Result{}, nil, false
	}

	res, err := r.giveUpAtMaxAttempts(ctx, nodeName, effectiveEquivalenceGroup, attemptCount, maxAttempts,
		eventWithToken, watcherInstance, healthEventStore)

	return res, err, true
}

// giveUpAtMaxAttempts labels the node remediation-failed and finalizes the event without creating
// a CR, for an equivalence group that has spent its attempt budget.
func (r *FaultRemediationReconciler) giveUpAtMaxAttempts(
	ctx context.Context,
	nodeName string,
	effectiveEquivalenceGroup string,
	attemptCount int,
	maxAttempts int,
	eventWithToken datastore.EventWithToken,
	watcherInstance datastore.ChangeStreamWatcher,
	healthEventStore datastore.HealthEventStore,
) (ctrl.Result, error) {
	slog.WarnContext(ctx, "Maximum remediation attempts reached for equivalence group, giving up",
		"node", nodeName,
		"group", effectiveEquivalenceGroup,
		"attemptCount", attemptCount,
		"maxAttempts", maxAttempts)

	metrics.EventsProcessed.WithLabelValues(metrics.CRStatusSkipped, nodeName).Inc()

	// Label the node remediation-failed, as #1543 asks, so it matches the CONTACT_SUPPORT
	// path operators are told to look for. This is rewritten on every capped event because
	// fault-quarantine and node-drainer re-stamp the label as new events arrive.
	if _, err := r.Config.StateManager.UpdateNVSentinelStateNodeLabel(ctx, nodeName,
		statemanager.RemediationFailedLabelValue, false); err != nil {
		slog.ErrorContext(ctx, "Error updating node label after reaching max remediation attempts",
			"node", nodeName,
			"label", statemanager.RemediationFailedLabelValue,
			"error", err)
		metrics.ProcessingErrors.WithLabelValues("label_update_error", nodeName).Inc()

		return ctrl.Result{}, fmt.Errorf("failed to label node %s as remediation-failed: %w", nodeName, err)
	}

	return r.markEventTerminalAndProcessed(ctx, healthEventStore, eventWithToken, watcherInstance,
		nodeName, false)
}

// handleEventCoveredByExistingCR routes a shouldCreate=false decision: an event behind a
// still-in-progress CR is requeued, an event covered by a terminal CR is finalized.
func (r *FaultRemediationReconciler) handleEventCoveredByExistingCR(
	ctx context.Context,
	decision existingCRDecision,
	eventWithToken datastore.EventWithToken,
	watcherInstance datastore.ChangeStreamWatcher,
	healthEventStore datastore.HealthEventStore,
	nodeName string,
) (ctrl.Result, error) {
	if decision.inProgress {
		return r.handleExistingCRInProgress(ctx, nodeName, decision.crName)
	}

	return r.handleExistingCRSkip(ctx, eventWithToken, watcherInstance, healthEventStore, nodeName, decision.crName,
		decision.remediated)
}

// closeStaleEquivalentEvents closes unresolved remediation-ready events that were
// covered by the remediation groups recorded on the node annotation.
//
// This runs when FQ sends UnQuarantined/Cancelled. At that point the quarantine
// session is over, so events waiting behind an equivalent in-progress CR must
// become durable terminal records; otherwise FR cold start can replay them and
// create duplicate maintenance CRs after the node is schedulable again. Live
// requeued events observe these terminal records through the pre-remediation
// datastore re-check (eventResolvedInStore) and stop requeueing.
//
// The cleanup is equivalence-group scoped. It only closes events whose computed
// remediation group, or a configured superseding group, matches a group from the
// remediation annotation snapshot.
func (r *FaultRemediationReconciler) closeStaleEquivalentEvents(
	ctx context.Context,
	nodeName string,
	status model.Status,
	cancelCreatedAt time.Time,
	remediationState *annotation.RemediationStateAnnotation,
	healthEventStore datastore.HealthEventStore,
) error {
	if healthEventStore == nil {
		return nil
	}

	coveredGroups := coveredEquivalenceGroups(status, cancelCreatedAt, remediationState)
	if len(coveredGroups) == 0 {
		return nil
	}

	remediated := status == model.UnQuarantined
	q := unresolvedRemediationReadyEventsQueryUpTo(nodeName, cancelCreatedAt)

	now := time.Now().UTC()

	closeBatch := func(batch []datastore.HealthEventWithStatus) error {
		return r.closeStaleEquivalentEventBatch(ctx, healthEventStore, nodeName, coveredGroups, remediated, now, batch)
	}

	return healthEventStore.FindHealthEventsByQueryBatched(ctx, q, coldStartBatchSize, closeBatch)
}

func coveredEquivalenceGroups(
	status model.Status,
	cancelCreatedAt time.Time,
	remediationState *annotation.RemediationStateAnnotation,
) map[string]struct{} {
	if remediationState == nil || len(remediationState.EquivalenceGroups) == 0 {
		return nil
	}

	coveredGroups := make(map[string]struct{}, len(remediationState.EquivalenceGroups))

	for groupName, groupState := range remediationState.EquivalenceGroups {
		// Counter-only entries track a spent attempt budget, not a remediation that ran.
		// Treating them as covered would close events this session never remediated.
		if groupState.MaintenanceCR == "" {
			continue
		}

		// For UnQuarantined, a CR belonging to a later quarantine session must not be treated as
		// coverage for earlier events.
		sessionTime := annotation.EffectiveSessionTime(groupState)
		if status == model.UnQuarantined && !cancelCreatedAt.IsZero() &&
			!sessionTime.IsZero() && sessionTime.After(cancelCreatedAt) {
			continue
		}

		coveredGroups[groupName] = struct{}{}
	}

	return coveredGroups
}

// closeStaleEquivalentEventBatch evaluates one datastore batch from
// closeStaleEquivalentEvents and writes the terminal remediation status for
// matching events.
func (r *FaultRemediationReconciler) closeStaleEquivalentEventBatch(
	ctx context.Context,
	healthEventStore datastore.HealthEventStore,
	nodeName string,
	coveredGroups map[string]struct{},
	remediated bool,
	now time.Time,
	batch []datastore.HealthEventWithStatus,
) error {
	for _, event := range batch {
		parsedEvent, err := eventutil.ParseHealthEventFromEvent(event.RawEvent)
		if err != nil {
			slog.WarnContext(ctx, "Skipping stale event cleanup for unparsable health event",
				"node", nodeName,
				"error", err)

			continue
		}

		groupConfig, err := common.GetGroupConfigForAction(
			r.Config.RemediationClient.GetConfig().RemediationActions,
			events.SelectedAction(parsedEvent.HealthEvent,
				parsedEvent.HealthEventStatus.GetRemediationDecision().GetAction()),
			parsedEvent.HealthEvent,
		)
		if err != nil || groupConfig == nil || !groupConfigMatchesAny(groupConfig, coveredGroups) {
			continue
		}

		documentID, err := utils.ExtractDocumentID(event.RawEvent)
		if err != nil {
			slog.WarnContext(ctx, "Skipping stale event cleanup for health event without document ID",
				"node", nodeName,
				"error", err)

			continue
		}

		statusUpdate := staleEquivalentEventStatus(parsedEvent, remediated, now)

		if err := healthEventStore.UpdateHealthEventStatus(ctx, documentID, statusUpdate); err != nil {
			return fmt.Errorf("failed to close stale equivalent event %s for node %s: %w",
				documentID, nodeName, err)
		}

		slog.InfoContext(ctx, "Closed stale equivalent remediation event",
			"node", nodeName,
			"eventID", documentID,
			"remediated", *statusUpdate.FaultRemediated)
	}

	return nil
}

// staleEquivalentEventStatus returns the terminal status that the session cleanup writes for an
// event. An event with a recorded stop stays not remediated, as in handleCancellationEvent, even
// when the session ends with a recovery.
func staleEquivalentEventStatus(
	event model.HealthEventWithStatus,
	remediated bool,
	now time.Time,
) datastore.HealthEventStatus {
	remediated = remediated && !event.HealthEventStatus.GetRemediationDecision().GetStopped()

	status := datastore.HealthEventStatus{FaultRemediated: &remediated}
	if remediated {
		status.LastRemediationTimestamp = timestamppb.New(now)
	}

	return status
}

// groupConfigMatchesAny reports whether the event's effective remediation group
// is covered by one of the groups already remediated for this quarantine session.
// Superseding groups count as coverage; for example, a node restart can cover a
// GPU reset event when reset declares restart as a superseding equivalence group.
func groupConfigMatchesAny(groupConfig *common.EquivalenceGroupConfig, groups map[string]struct{}) bool {
	if _, ok := groups[groupConfig.EffectiveEquivalenceGroup]; ok {
		return true
	}

	for _, groupName := range groupConfig.SupersedingEquivalenceGroups {
		if _, ok := groups[groupName]; ok {
			return true
		}
	}

	return false
}

// unresolvedRemediationReadyEventsQueryUpTo returns the cold-start-style query for
// events that are drained/quarantined and still lack a fault-remediation terminal status,
// bounded to events created at or before maxCreatedAt when maxCreatedAt is non-zero.
func unresolvedRemediationReadyEventsQueryUpTo(nodeName string, maxCreatedAt time.Time) datastore.QueryBuilder {
	cond := unresolvedRemediationReadyEventsCondition(nodeName)
	if !maxCreatedAt.IsZero() {
		cond = query.And(cond, query.Lte("createdAt", maxCreatedAt))
	}

	return query.New().Build(cond)
}

// unresolvedRemediationReadyEventsCondition is the reusable condition form of
// unresolvedRemediationReadyEventsQuery, used when composing larger queries.
func unresolvedRemediationReadyEventsCondition(nodeName string) query.Condition {
	conditions := []query.Condition{
		query.In("healtheventstatus.nodequarantined",
			[]any{string(model.Quarantined), string(model.AlreadyQuarantined)}),
		query.In("healtheventstatus.userpodsevictionstatus.status",
			[]any{string(model.StatusSucceeded), string(model.AlreadyDrained)}),
		query.Eq("healtheventstatus.faultremediated", nil),
	}

	if nodeName != "" {
		conditions = append([]query.Condition{query.Eq("healthevent.nodename", nodeName)}, conditions...)
	}

	return query.And(conditions...)
}

// handleExistingCRSkip finalizes an event covered by an equivalent maintenance CR that
// reached a terminal state: logs, records metrics, writes the remediated status when the
// completed CR covers the event, marks the event processed, and returns.
func (r *FaultRemediationReconciler) handleExistingCRSkip(
	ctx context.Context,
	eventWithToken datastore.EventWithToken,
	watcherInstance datastore.ChangeStreamWatcher,
	healthEventStore datastore.HealthEventStore,
	nodeName, existingCR string,
	existingCRRemediated bool,
) (ctrl.Result, error) {
	span := tracing.SpanFromContext(ctx)
	slog.InfoContext(ctx, "Skipping event for node due to existing CR",
		"node", nodeName,
		"existingCR", existingCR)

	span.SetAttributes(
		attribute.String("fault_remediation.skip_reason", "existing_cr_found"),
		attribute.String("fault_remediation.existing_cr.name", existingCR),
	)

	metrics.EventsProcessed.WithLabelValues(metrics.CRStatusSkipped, nodeName).Inc()

	if existingCRRemediated {
		if err := r.updateNodeRemediatedStatus(ctx, healthEventStore, eventWithToken, true); err != nil {
			return ctrl.Result{}, err
		}
	}

	if err := safeMarkProcessed(ctx, watcherInstance, eventWithToken.ResumeToken, nodeName); err != nil {
		return ctrl.Result{}, err
	}

	return ctrl.Result{}, nil
}

// handleExistingCRInProgress requeues an event whose equivalence group is covered by a
// maintenance CR that has not reached a terminal state yet. The event is deliberately
// neither checkpointed nor finalized: a post-reboot event can arrive while the covering
// CR is still InProgress, and dropping it here would strand the node with an actionable
// fault but no remediation (issue #1536). Requeueing re-evaluates the CR until it becomes
// terminal; evaluateExistingCR then either marks the event remediated (event covered by
// the completed remediation session) or allows a new CR (post-session event or failed CR).
func (r *FaultRemediationReconciler) handleExistingCRInProgress(
	ctx context.Context,
	nodeName, existingCR string,
) (ctrl.Result, error) {
	requeueDelay := r.inProgressRequeueDelay()

	span := tracing.SpanFromContext(ctx)
	slog.InfoContext(ctx, "Existing CR is still in progress, requeueing event until the CR reaches a terminal state",
		"node", nodeName,
		"existingCR", existingCR,
		"requeueAfter", requeueDelay)

	span.SetAttributes(
		attribute.String("fault_remediation.skip_reason", "existing_cr_in_progress"),
		attribute.String("fault_remediation.existing_cr.name", existingCR),
	)

	metrics.EventsProcessed.WithLabelValues(metrics.CRStatusWaiting, nodeName).Inc()

	return ctrl.Result{RequeueAfter: requeueDelay}, nil
}

func (r *FaultRemediationReconciler) inProgressRequeueDelay() time.Duration {
	if r.Config.InProgressRequeueDelay > 0 {
		return r.Config.InProgressRequeueDelay
	}

	return defaultInProgressRequeueDelay
}

// runLogCollectorAndRemediate runs the log collector, then performs remediation and updates status.
// Returns a non-zero ctrl.Result if the log collector requested a requeue; otherwise Result{}, and any error.
func (r *FaultRemediationReconciler) runLogCollectorAndRemediate(
	ctx context.Context,
	healthEvent *protos.HealthEvent,
	healthEventWithStatus *events.HealthEventDoc,
	eventWithToken datastore.EventWithToken,
	watcherInstance datastore.ChangeStreamWatcher,
	healthEventStore datastore.HealthEventStore,
	groupConfig *common.EquivalenceGroupConfig,
	nodeName string,
) (ctrl.Result, error) {
	span := tracing.SpanFromContext(ctx)

	// Give up before log collection when the group is already capped; see tryStopIfAlreadyCapped. The cap does not
	// count a tier past the first of an escalation ladder.
	maxAttempts := r.Config.RemediationClient.GetConfig().MaxRemediationAttempts
	if healthEventWithStatus.Escalated {
		maxAttempts = 0
	}

	if maxAttempts > 0 {
		result, err, done := r.tryStopIfAlreadyCapped(ctx, nodeName, groupConfig.EffectiveEquivalenceGroup,
			maxAttempts, eventWithToken, watcherInstance, healthEventStore)
		if done {
			span.SetAttributes(attribute.String("fault_remediation.status", "max_attempts_reached"))

			return result, err
		}
	}

	result, err := r.runLogCollector(ctx, healthEvent, healthEventWithStatus.ID)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("error running log collector: %w", err)
	}

	if !result.IsZero() {
		return result, nil
	}

	// Count the attempt only after log collection completes. The collector requeues this event
	// while its Job is running, and those polling passes are not remediation attempts.
	if maxAttempts > 0 {
		result, err, done := r.tryStopAtMaxAttempts(ctx, nodeName, groupConfig.EffectiveEquivalenceGroup,
			maxAttempts, eventWithToken, watcherInstance, healthEventStore)
		if done {
			span.SetAttributes(attribute.String("fault_remediation.status", "max_attempts_reached"))

			return result, err
		}
	}

	_, performRemediationErr := r.performRemediation(ctx, healthEventWithStatus, groupConfig)

	return r.recordRemediationResult(ctx, span, healthEventStore, eventWithToken, nodeName, performRemediationErr)
}

// recordRemediationResult stores the outcome of a remediation attempt.
func (r *FaultRemediationReconciler) recordRemediationResult(ctx context.Context, span oteltrace.Span,
	healthEventStore datastore.HealthEventStore, eventWithToken datastore.EventWithToken, nodeName string,
	performRemediationErr error,
) (ctrl.Result, error) {
	nodeRemediatedStatus := performRemediationErr == nil
	if performRemediationErr != nil {
		span.SetAttributes(
			attribute.String("fault_remediation.error.type", "perform_remediation_error"),
			attribute.String("fault_remediation.error.message", performRemediationErr.Error()),
		)
		tracing.RecordError(span, performRemediationErr)
	}

	if err := r.updateNodeRemediatedStatus(ctx, healthEventStore, eventWithToken, nodeRemediatedStatus); err != nil {
		metrics.ProcessingErrors.WithLabelValues("update_status_error", nodeName).Inc()
		slog.ErrorContext(ctx, "Error updating remediation status for node", "error", err)
		tracing.RecordError(span, err)
		span.SetAttributes(
			attribute.String("fault_remediation.error.type", "update_status_error"),
			attribute.String("fault_remediation.error.message", err.Error()),
		)

		return ctrl.Result{}, errors.Join(performRemediationErr, err)
	}

	if performRemediationErr != nil {
		return ctrl.Result{}, performRemediationErr
	}

	return ctrl.Result{}, nil
}

// safeMarkProcessed advances the resume token for live stream events.
// Cold-start events carry an empty ResumeToken; calling MarkProcessed
// with an empty token would incorrectly advance the checkpoint to the
// current change-stream cursor position, potentially skipping live
// events that haven't been processed yet.
func safeMarkProcessed(ctx context.Context, w datastore.ChangeStreamWatcher, token []byte, node string) error {
	if len(token) == 0 {
		return nil
	}

	ctx, span := tracing.StartSpan(ctx, "fault_remediation.mark_processed")
	defer span.End()

	if err := w.MarkProcessed(ctx, token); err != nil {
		metrics.ProcessingErrors.WithLabelValues("mark_processed_error", node).Inc()
		slog.ErrorContext(ctx, "Error updating resume token", "error", err)

		tracing.RecordError(span, err)
		span.SetAttributes(
			attribute.String("fault_remediation.error.type", "mark_processed_error"),
			attribute.String("fault_remediation.error.message", err.Error()),
		)

		return fmt.Errorf("failed to mark event as processed: %w", err)
	}

	return nil
}

// markProcessedOrError marks the event processed and returns (Result{}, nil) or (zero, err).
func (r *FaultRemediationReconciler) markProcessedOrError(
	ctx context.Context,
	watcherInstance datastore.ChangeStreamWatcher,
	eventWithToken datastore.EventWithToken,
	nodeName string,
) (ctrl.Result, error) {
	if err := safeMarkProcessed(ctx, watcherInstance, eventWithToken.ResumeToken, nodeName); err != nil {
		return ctrl.Result{}, err
	}

	return ctrl.Result{}, nil
}

// markEventTerminalAndProcessed writes faultRemediated and advances the change-stream token.
// Used when the target Node no longer exists so the event is not retried.
func (r *FaultRemediationReconciler) markEventTerminalAndProcessed(
	ctx context.Context,
	healthEventStore datastore.HealthEventStore,
	eventWithToken datastore.EventWithToken,
	watcherInstance datastore.ChangeStreamWatcher,
	nodeName string,
	remediated bool,
) (ctrl.Result, error) {
	if err := r.updateNodeRemediatedStatus(ctx, healthEventStore, eventWithToken, remediated); err != nil {
		return ctrl.Result{}, err
	}

	return r.markProcessedOrError(ctx, watcherInstance, eventWithToken, nodeName)
}

func (r *FaultRemediationReconciler) updateNodeRemediatedStatus(
	ctx context.Context,
	healthEventStore datastore.HealthEventStore,
	eventWithToken datastore.EventWithToken,
	nodeRemediatedStatus bool,
) error {
	ctx, statusSpan := tracing.StartSpan(ctx, "fault_remediation.remediation_status_updated")
	defer statusSpan.End()

	statusSpan.SetAttributes(
		attribute.Bool("fault_remediation.status", nodeRemediatedStatus),
	)

	documentID, err := utils.ExtractDocumentID(eventWithToken.Event)
	if err != nil {
		tracing.RecordError(statusSpan, err)
		statusSpan.SetAttributes(
			attribute.String("fault_remediation.error.type", "extract_document_id_error"),
			attribute.String("fault_remediation.error.message", err.Error()),
		)

		return err
	}

	// Create status object for the update
	status := datastore.HealthEventStatus{}
	faultRemediated := nodeRemediatedStatus
	status.FaultRemediated = &faultRemediated

	// If remediation was successful, set the timestamp
	if nodeRemediatedStatus {
		now := time.Now().UTC()
		status.LastRemediationTimestamp = timestamppb.New(now)
	}

	// Use the healthEventStore to update the status with retries
	slog.InfoContext(ctx, "Updating health event with ID", "id", documentID)

	err = healthEventStore.UpdateHealthEventStatus(ctx, documentID, status)
	if err != nil {
		tracing.RecordError(statusSpan, err)
		statusSpan.SetAttributes(
			attribute.String("fault_remediation.error.type", "update_health_event_status_error"),
			attribute.String("fault_remediation.error.message", err.Error()),
		)

		return fmt.Errorf("error updating document with ID: %v, error: %w", documentID, err)
	}

	if spanID := tracing.SpanIDFromSpan(statusSpan); spanID != "" {
		if updateErr := healthEventStore.UpdateSpanID(ctx, documentID,
			tracing.ServiceFaultRemediation, spanID); updateErr != nil {
			slog.WarnContext(ctx, "Failed to write fault_remediation span ID to document", "id", documentID, "error", updateErr)
		}
	}

	slog.InfoContext(ctx, "Health event has been updated with status",
		"id", documentID,
		"status", nodeRemediatedStatus)

	return nil
}

// recordRemediationDecision records the entry of maintenance.actions that fault-remediation
// uses for the event, before the existing CR check, the log collector and the CR. With no stop,
// the entry is the selected action of the event.
func (r *FaultRemediationReconciler) recordRemediationDecision(
	ctx context.Context,
	healthEventStore datastore.HealthEventStore,
	eventWithToken datastore.EventWithToken,
	healthEventWithStatus *events.HealthEventDoc,
) error {
	decision := &protos.RemediationDecision{Action: healthEventWithStatus.ActionName()}

	// The event of a fault that moves to its next tier can have the decision of the tier before, recorded while that
	// tier still ran. The decision of the new tier replaces it.
	recorded := healthEventWithStatus.HealthEventStatus.GetRemediationDecision()
	if healthEventWithStatus.Escalation != nil && recorded != nil && !recorded.GetStopped() &&
		recorded.GetAction() != decision.GetAction() {
		healthEventWithStatus.HealthEventStatus.RemediationDecision = nil
	}

	return r.storeRemediationDecision(ctx, healthEventStore, eventWithToken, healthEventWithStatus, decision)
}

// storeRemediationDecision writes decision to the status of the event: an action, or a stop.
//
// The record is written once. A later pass for the same event, for example while the log
// collector runs, finds the record in its status and keeps it, even if the decision would now be
// different. The record is also set on the in-memory status, so that a pass that reuses the
// event without a new read finds it too.
func (r *FaultRemediationReconciler) storeRemediationDecision(
	ctx context.Context,
	healthEventStore datastore.HealthEventStore,
	eventWithToken datastore.EventWithToken,
	healthEventWithStatus *events.HealthEventDoc,
	decision *protos.RemediationDecision,
) error {
	if healthEventWithStatus.HealthEventStatus.GetRemediationDecision() != nil {
		return nil
	}

	documentID, err := utils.ExtractDocumentID(eventWithToken.Event)
	if err != nil {
		return err
	}

	status := datastore.HealthEventStatus{
		RemediationDecision: &datastore.RemediationDecision{
			RuleSet: decision.GetRuleSet(),
			Action:  decision.GetAction(),
			Stopped: decision.GetStopped(),
		},
	}

	if err := healthEventStore.UpdateHealthEventStatus(ctx, documentID, status); err != nil {
		return fmt.Errorf("error recording remediation decision for document with ID: %v, error: %w", documentID, err)
	}

	if healthEventWithStatus.HealthEventStatus != nil {
		healthEventWithStatus.HealthEventStatus.RemediationDecision = decision
	}

	slog.InfoContext(ctx, "Recorded remediation decision",
		"id", documentID,
		"action", decision.GetAction(),
		"stopped", decision.GetStopped(),
		"ruleSet", decision.GetRuleSet())

	return nil
}

// removeFinishedCRGroups removes the groups whose finished CR a new CR of the event's equivalence group replaces. It
// runs only once the event goes on to remediation, so the finished CRs keep covering the other events until then.
func (r *FaultRemediationReconciler) removeFinishedCRGroups(ctx context.Context, nodeName string,
	groups []string) error {
	if len(groups) == 0 {
		return nil
	}

	if err := r.annotationManager.RemoveGroupsFromState(ctx, nodeName, groups); err != nil {
		return fmt.Errorf("failed to remove groups from annotation: %w", err)
	}

	return nil
}

// evaluateExistingCRStatus decides, without changing the node, whether a CR of the event's equivalence group holds or
// covers the event. When it allows a new CR, it also returns the groups whose finished CR the new CR replaces.
func (r *FaultRemediationReconciler) evaluateExistingCRStatus(ctx context.Context, healthEvent *protos.HealthEvent,
	eventCreatedAt time.Time, groupConfig *common.EquivalenceGroupConfig) (existingCRDecision, []string, error) {
	nodeName := healthEvent.NodeName
	allowCreate := existingCRDecision{shouldCreate: true}

	if groupConfig == nil {
		return allowCreate, nil, nil
	}

	state, _, err := r.annotationManager.GetRemediationState(ctx, nodeName)
	if err != nil {
		slog.ErrorContext(ctx, "Error getting remediation state", "node", nodeName, "error", err)
		return allowCreate, nil, fmt.Errorf("error getting remediation state: %w", err)
	}

	if state == nil {
		slog.WarnContext(ctx, "Remediation state is nil for node, allowing CR creation",
			"node", nodeName)

		return allowCreate, nil, nil
	}

	statusChecker := r.Config.RemediationClient.GetStatusChecker()
	if statusChecker == nil {
		slog.WarnContext(ctx, "Status checker is not available, allowing creation")
		return allowCreate, nil, nil
	}

	groupStates := sortedEquivalenceGroupStates(common.FilterEquivalenceGroupStates(groupConfig, state))

	decision, groupsToRemove, err := r.evaluateExistingCRs(
		ctx, statusChecker, groupStates, groupConfig.EffectiveEquivalenceGroup, eventCreatedAt, nodeName)
	if err != nil {
		return existingCRDecision{}, nil, err
	}

	if !decision.shouldCreate {
		return decision, nil, nil
	}

	return allowCreate, groupsToRemove, nil
}

// evaluateExistingCRs walks the recorded groups newest first and returns the first decision
// that blocks creating a new CR, along with the groups whose CR is finished and can be cleared.
func (r *FaultRemediationReconciler) evaluateExistingCRs(
	ctx context.Context,
	statusChecker crstatus.CRStatusCheckerInterface,
	groupStates []namedEquivalenceGroupState,
	effectiveGroup string,
	eventCreatedAt time.Time,
	nodeName string,
) (existingCRDecision, []string, error) {
	var groupsToRemove []string

	for _, groupState := range groupStates {
		// A counter-only entry (attempt budget kept after a failed CR was cleared) has no CR
		// to evaluate; skipping it avoids a pointless lookup for an empty action name.
		if groupState.state.MaintenanceCR == "" {
			continue
		}

		decision, err := r.evaluateExistingCR(ctx, statusChecker, groupState, effectiveGroup, eventCreatedAt, nodeName)
		if err != nil {
			return existingCRDecision{}, nil, err
		}

		if !decision.shouldCreate {
			return decision, nil, nil
		}

		if decision.removeGroup {
			groupsToRemove = append(groupsToRemove, groupState.name)
		}
	}

	return existingCRDecision{shouldCreate: true}, groupsToRemove, nil
}

type existingCRDecision struct {
	shouldCreate bool
	crName       string
	remediated   bool
	removeGroup  bool
	// inProgress marks a shouldCreate=false decision caused by a covering CR that has
	// not reached a terminal state yet. Such events must be retried, not finalized.
	inProgress bool
}

func (r *FaultRemediationReconciler) evaluateExistingCR(
	ctx context.Context,
	statusChecker crstatus.CRStatusCheckerInterface,
	groupState namedEquivalenceGroupState,
	effectiveGroup string,
	eventCreatedAt time.Time,
	nodeName string,
) (existingCRDecision, error) {
	crName := groupState.state.MaintenanceCR

	crState, err := statusChecker.GetCRState(ctx, groupState.state.ActionName, crName, groupState.name)
	if err != nil {
		return existingCRDecision{}, err
	}

	switch crState {
	case crstatus.CRStateInProgress:
		slog.InfoContext(ctx, "CR exists and is in progress, waiting for terminal state",
			"node", nodeName, "crName", crName)

		return existingCRDecision{shouldCreate: false, crName: crName, inProgress: true}, nil
	case crstatus.CRStateSucceeded:
		return r.evaluateSucceededCR(ctx, groupState, effectiveGroup, eventCreatedAt, nodeName), nil
	case crstatus.CRStateNotFound, crstatus.CRStateFailed:
		slog.InfoContext(ctx, "CR completed or failed, allowing retry", "node", nodeName, "crName", crName)

		return existingCRDecision{shouldCreate: true, removeGroup: true}, nil
	default:
		slog.WarnContext(ctx, "Unknown CR state, allowing retry", "node", nodeName, "crName", crName, "state", crState)

		return existingCRDecision{shouldCreate: true, removeGroup: true}, nil
	}
}

func (r *FaultRemediationReconciler) evaluateSucceededCR(
	ctx context.Context,
	groupState namedEquivalenceGroupState,
	effectiveGroup string,
	eventCreatedAt time.Time,
	nodeName string,
) existingCRDecision {
	crName := groupState.state.MaintenanceCR
	if eventCoveredByRemediationSession(eventCreatedAt, groupState.state.CreatedAt) {
		slog.InfoContext(ctx, "CR completed successfully, marking same-session equivalent event remediated",
			"node", nodeName, "crName", crName)

		return existingCRDecision{shouldCreate: false, crName: crName, remediated: true}
	}

	slog.InfoContext(ctx, "CR completed successfully but event is outside remediation session, allowing new CR",
		"node", nodeName, "crName", crName)

	// Only an event of the same effective group replaces a succeeded session; a superseded
	// group event must leave the superseding group's record intact so pending events of the
	// superseding session are still covered.
	return existingCRDecision{shouldCreate: true, removeGroup: groupState.name == effectiveGroup}
}

func eventCoveredByRemediationSession(eventCreatedAt, remediationCreatedAt time.Time) bool {
	if eventCreatedAt.IsZero() || remediationCreatedAt.IsZero() {
		return false
	}

	return !eventCreatedAt.After(remediationCreatedAt)
}

type namedEquivalenceGroupState struct {
	name  string
	state annotation.EquivalenceGroupState
}

func sortedEquivalenceGroupStates(
	groupStates map[string]annotation.EquivalenceGroupState,
) []namedEquivalenceGroupState {
	sortedStates := make([]namedEquivalenceGroupState, 0, len(groupStates))
	for groupName, groupState := range groupStates {
		sortedStates = append(sortedStates, namedEquivalenceGroupState{name: groupName, state: groupState})
	}

	sort.Slice(sortedStates, func(i, j int) bool {
		return sortedStates[i].state.CreatedAt.After(sortedStates[j].state.CreatedAt)
	})

	return sortedStates
}

// parseHealthEvent extracts and parses health event from change stream event
// The eventWithToken.Event is already the fullDocument extracted by the store-client
func (r *FaultRemediationReconciler) parseHealthEvent(ctx context.Context, eventWithToken datastore.EventWithToken,
	watcherInstance datastore.ChangeStreamWatcher) (events.HealthEventDoc, error) {
	var result events.HealthEventDoc

	// Use the shared parsing utility
	healthEventWithStatus, err := eventutil.ParseHealthEventFromEvent(eventWithToken.Event)
	if err != nil {
		// Determine the appropriate error label based on the error message
		errorLabel := "parse_event_error"
		errMsg := err.Error()

		if strings.Contains(errMsg, "failed to marshal") {
			errorLabel = "marshal_error"
		} else if strings.Contains(errMsg, "failed to unmarshal") ||
			strings.Contains(errMsg, "health event is nil") ||
			strings.Contains(errMsg, "node quarantined status is nil") {
			// failed to unmarshal covers JSON unmarshal errors
			// nil checks cover struct validation errors after unmarshaling
			errorLabel = "unmarshal_doc_error"
		}

		metrics.ProcessingErrors.WithLabelValues(errorLabel, "unknown").Inc()
		slog.ErrorContext(ctx, "Error parsing health event", "error", err)

		_ = safeMarkProcessed(context.Background(), watcherInstance, eventWithToken.ResumeToken, "unknown")

		return result, fmt.Errorf("error parsing health event: %w", err)
	}

	// Extract document ID and wrap into HealthEventDoc
	documentID, err := utils.ExtractDocumentID(eventWithToken.Event)
	if err != nil {
		metrics.ProcessingErrors.WithLabelValues("extract_id_error", "unknown").Inc()
		slog.ErrorContext(ctx, "Error extracting document ID", "error", err)

		_ = safeMarkProcessed(context.Background(), watcherInstance, eventWithToken.ResumeToken, "unknown")

		return result, fmt.Errorf("error extracting document ID: %w", err)
	}

	result.ID = documentID
	result.HealthEventWithStatus = healthEventWithStatus

	return result, nil
}

// StartWatcherStream starts the watcher stream for non-controller-runtime managed mode.
// This method should not be used when running under controller-runtime management;
// use SetupWithManager instead for ctrl-runtime integration.
func (r *FaultRemediationReconciler) StartWatcherStream(ctx context.Context) {
	r.Watcher.Start(ctx)
}

// CloseAll closes all resources (datastore and watcher) and aggregates any errors.
// It attempts to close all resources even if individual Close operations fail.
func (r *FaultRemediationReconciler) CloseAll(ctx context.Context) error {
	var errs []error

	if err := r.ds.Close(ctx); err != nil {
		slog.ErrorContext(ctx, "failed to close datastore", "error", err)
		errs = append(errs, err)
	}

	// Kubernetes mode has no change stream, so it has no watcher.
	if r.Watcher != nil {
		if err := r.Watcher.Close(ctx); err != nil {
			slog.ErrorContext(ctx, "failed to close Watcher", "error", err)
			errs = append(errs, err)
		}
	}

	return errors.Join(errs...)
}

// SetupWithManager configures the reconciler for controller-runtime managed operation.
// It starts the watcher stream and returns a done channel that is closed when the event
// adapter goroutine exits. Callers should monitor this channel: if it closes while the
// context is still active, the change stream died unexpectedly and the pod should exit.
func (r *FaultRemediationReconciler) SetupWithManager(ctx context.Context, mgr ctrl.Manager) (<-chan struct{}, error) {
	r.Watcher.Start(ctx)

	typedCh, watcherDone := AdaptEvents(ctx, r.Watcher)

	r.coldStartCh = make(chan event.TypedGenericEvent[reconcileRequest], coldStartBatchSize)

	enqueueHandler := handler.TypedFuncs[reconcileRequest, reconcileRequest]{
		GenericFunc: func(
			ctx context.Context,
			e event.TypedGenericEvent[reconcileRequest],
			q workqueue.TypedRateLimitingInterface[reconcileRequest],
		) {
			q.Add(e.Object)
		},
	}

	err := builder.TypedControllerManagedBy[reconcileRequest](mgr).
		Named("fault-remediation-controller").
		WatchesRawSource(source.TypedChannel(typedCh, enqueueHandler)).
		WatchesRawSource(source.TypedChannel(r.coldStartCh, enqueueHandler)).
		Complete(r)

	return watcherDone, err
}

// HandleColdStart queries for health events that need remediation or cancellation
// cleanup after a restart. Events are enqueued into the controller-runtime workqueue
// via the cold start channel so they get full requeue/retry semantics — the same
// processing path as live change stream events.
func (r *FaultRemediationReconciler) HandleColdStart(ctx context.Context) {
	if r.Config.StartFresh {
		slog.Info("Skipping cold start because resume-control CREATE was consumed")
		return
	}

	slog.Info("Handling cold start: checking for unremediated events")

	condition := query.Or(
		// Quarantined + drained but not yet remediated
		unresolvedRemediationReadyEventsCondition(""),
		// Cancelled/unquarantined events that haven't been marked complete
		query.And(
			query.In("healtheventstatus.nodequarantined",
				[]any{string(model.UnQuarantined), string(model.Cancelled)}),
			query.Eq("healtheventstatus.faultremediated", nil),
		),
	)
	if !r.Config.ColdStartAfterTime.IsZero() {
		condition = query.And(
			query.Gt("createdAt", r.Config.ColdStartAfterTime),
			condition,
		)
	}

	q := query.New().Build(condition)

	enqueued := 0

	err := r.healthEventStore.FindHealthEventsByQueryBatched(
		ctx,
		q,
		coldStartBatchSize,
		func(healthEvents []datastore.HealthEventWithStatus) error {
			for _, healthEvent := range healthEvents {
				documentID, err := utils.ExtractDocumentID(healthEvent.RawEvent)
				if err != nil {
					slog.WarnContext(ctx, "Skipping cold-start health event without a document ID", "error", err)

					continue
				}

				request := reconcileRequest{documentID: documentID}

				select {
				case r.coldStartCh <- event.TypedGenericEvent[reconcileRequest]{Object: request}:
					enqueued++
				case <-ctx.Done():
					return ctx.Err()
				}
			}

			return nil
		},
	)
	if err != nil {
		slog.Error("Cold start query failed", "error", err)
		return
	}

	slog.Info("Cold start: enqueued events for processing", "count", enqueued)
}

// AdaptEvents transforms the watcher's stream of EventWithToken into a channel of
// controller-runtime TypedGenericEvent that names each event by document ID instead of
// carrying the decoded document. It spawns a goroutine that continuously reads from the
// watcher until either the context is cancelled or the event channel is closed.
// The returned done channel is closed when the adapter goroutine exits. If the event channel
// closed while the context was still active, this indicates the change stream died unexpectedly.
//
// The per-event resume token travels on the queue item rather than being checkpointed here,
// because fault-remediation advances the stream position only once an event is finalised.
// The one exception is an event with no document ID: it can never be fetched, so it is
// dropped and checkpointed immediately instead of being queued.
func AdaptEvents(
	ctx context.Context,
	watcherInstance datastore.ChangeStreamWatcher,
) (<-chan event.TypedGenericEvent[reconcileRequest], <-chan struct{}) {
	out := make(chan event.TypedGenericEvent[reconcileRequest])
	done := make(chan struct{})
	in := watcherInstance.Events()

	go func() {
		defer close(out)
		defer close(done)

		for {
			select {
			case <-ctx.Done():
				return
			case e, ok := <-in:
				if !ok {
					return
				}

				if !queueEventByDocumentID(ctx, e, watcherInstance, out) {
					return
				}
			}
		}
	}()

	return out, done
}

// queueEventByDocumentID hands one live event downstream as a document ID plus its resume
// token, so the worker can load the document and checkpoint once the event is finalised.
// An event with no document ID is dropped and checkpointed instead of queued.
func queueEventByDocumentID(
	ctx context.Context,
	e datastore.EventWithToken,
	watcherInstance datastore.ChangeStreamWatcher,
	out chan<- event.TypedGenericEvent[reconcileRequest],
) (keepReading bool) {
	documentID, err := utils.ExtractDocumentID(e.Event)
	if err != nil {
		// Matches what parseHealthEvent did when it owned this failure: drop the event and
		// advance past it, because retrying a document with no ID can never succeed.
		metrics.ProcessingErrors.WithLabelValues("extract_id_error", "unknown").Inc()
		slog.ErrorContext(ctx, "Dropping event without a document ID", "error", err)

		if markErr := safeMarkProcessed(ctx, watcherInstance, e.ResumeToken, "unknown"); markErr != nil {
			slog.ErrorContext(ctx, "Failed to checkpoint dropped event", "error", markErr)
		}

		return true
	}

	request := reconcileRequest{
		documentID:  documentID,
		resumeToken: string(e.ResumeToken),
	}

	select {
	case out <- event.TypedGenericEvent[reconcileRequest]{Object: request}:
		return true
	case <-ctx.Done():
		return false
	}
}
