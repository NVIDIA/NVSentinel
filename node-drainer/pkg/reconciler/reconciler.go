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
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/restmapper"

	"github.com/nvidia/nvsentinel/commons/pkg/eventutil"
	"github.com/nvidia/nvsentinel/commons/pkg/nodeloop"
	"github.com/nvidia/nvsentinel/commons/pkg/statemanager"
	"github.com/nvidia/nvsentinel/commons/pkg/tracing"
	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/common"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/healthEventsAnnotation"
	"github.com/nvidia/nvsentinel/node-drainer/pkg/config"
	"github.com/nvidia/nvsentinel/node-drainer/pkg/customdrain"
	"github.com/nvidia/nvsentinel/node-drainer/pkg/evaluator"
	"github.com/nvidia/nvsentinel/node-drainer/pkg/informers"
	"github.com/nvidia/nvsentinel/node-drainer/pkg/metrics"
	"github.com/nvidia/nvsentinel/node-drainer/pkg/queue"
	"github.com/nvidia/nvsentinel/store-client/pkg/client"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
	"github.com/nvidia/nvsentinel/store-client/pkg/utils"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Document field and update-operator names used in datastore queries.
const (
	fieldID          = "_id"
	opSet            = "$set"
	drainDecisionKey = "healtheventstatus.draindecision"
)

// errDrainDecisionAlreadyRecorded means another writer stored the decision first.
// The status update did not match, so the queue retries and follows the stored record.
var errDrainDecisionAlreadyRecorded = fmt.Errorf("%w: drain decision already recorded", queue.ErrDrainInProgress)

// builtInDrainCoveredFrom lists the node state label values that move to drain-succeeded when an event that recorded
// the built-in drain is covered by the completed drain of another event.
var builtInDrainCoveredFrom = []statemanager.NVSentinelStateLabelValue{
	statemanager.QuarantinedLabelValue, statemanager.DrainingLabelValue,
	statemanager.DrainStoppedLabelValue,
}

type eventStatus struct {
	status    model.Status
	createdAt time.Time
	// builtInDrain is set once the event drains the node with the built-in drain. See markDrainSucceeded.
	builtInDrain bool
}

type eventStatusMap map[string]eventStatus

type cancellationCutoff struct {
	createdAt time.Time
}

type Reconciler struct {
	Config              config.ReconcilerConfig
	NodeEvictionContext sync.Map
	DryRun              bool
	queueManager        queue.EventQueueManager
	informers           *informers.Informers
	evaluator           evaluator.DrainEvaluator
	kubernetesClient    kubernetes.Interface
	databaseClient      queue.DataStore
	healthEventStore    datastore.HealthEventStore
	customDrainClient   *customdrain.Client
	nodeEventsMap       map[string]eventStatusMap
	cancelledNodes      map[string]cancellationCutoff
	nodeEventsMapMu     sync.Mutex
	// deletedNodeCancels holds the IDs of events whose node was found deleted and whose
	// cancellation has not finished, as when their DrainRequest could not be deleted. Their retry
	// finishes the cancellation without looking at the node again: a node of the same name may
	// have registered meanwhile, and the old node's DrainRequest must not drain it. A restart
	// forgets them, and the event is then evaluated again.
	deletedNodeCancels sync.Map

	// Kubernetes mode only (ADR-067). RunNodeStore sets them, so database mode keeps the zero values.
	nodeStore datastore.NodeStore // the NodeHealth objects
	loop      *nodeloop.Loop      // the queue of node names and its worker
	draining  sync.Map            // the names of the nodes whose last pass left a Running drain record
}

// NewReconciler creates the drain evaluator and registers the reconciler with its event queue.
// It returns an error if policy compilation or custom-drain client initialization fails.
func NewReconciler(
	cfg config.ReconcilerConfig,
	dryRunEnabled bool,
	kubeClient kubernetes.Interface,
	informersInstance *informers.Informers,
	databaseClient queue.DataStore,
	healthEventStore datastore.HealthEventStore,
	dynamicClient dynamic.Interface,
	restMapper *restmapper.DeferredDiscoveryRESTMapper,
) (*Reconciler, error) {
	queueManager := queue.NewEventQueueManager(cfg.RequeueBackoffBase)

	var customDrainClient *customdrain.Client

	if cfg.TomlConfig.CustomDrain.Enabled {
		var err error

		customDrainClient, err = customdrain.NewClient(cfg.TomlConfig.CustomDrain, dynamicClient, restMapper, dryRunEnabled)
		if err != nil {
			return nil, fmt.Errorf("failed to initialize custom drain client: %w", err)
		}
	}

	drainEvaluator, err := evaluator.NewNodeDrainEvaluator(cfg.TomlConfig, informersInstance, customDrainClient)
	if err != nil {
		return nil, fmt.Errorf("failed to initialize drain evaluator: %w", err)
	}

	if dryRunEnabled && cfg.StateManager != nil {
		cfg.StateManager = statemanager.NewDryRunStateManager(cfg.StateManager)
	}

	reconciler := &Reconciler{
		Config:              cfg,
		NodeEvictionContext: sync.Map{},
		DryRun:              dryRunEnabled,
		queueManager:        queueManager,
		informers:           informersInstance,
		evaluator:           drainEvaluator,
		kubernetesClient:    kubeClient,
		databaseClient:      databaseClient,
		healthEventStore:    healthEventStore,
		customDrainClient:   customDrainClient,
		nodeEventsMap:       make(map[string]eventStatusMap),
		cancelledNodes:      make(map[string]cancellationCutoff),
	}

	queueManager.SetDataStoreEventProcessor(reconciler)

	return reconciler, nil
}

func (r *Reconciler) GetQueueManager() queue.EventQueueManager {
	return r.queueManager
}

func (r *Reconciler) GetCustomDrainClient() *customdrain.Client {
	return r.customDrainClient
}

func (r *Reconciler) Shutdown() {
	r.queueManager.Shutdown()
}

// PreprocessAndEnqueueEvent preprocesses an event from the change stream before enqueueing it.
// This function:
// 1. Extracts and unmarshals the health event
// 2. Skips events already in terminal status
// 3. Sets the initial status to InProgress (idempotent - only updates if not already set)
// 4. Enqueues the event to the processing queue
//
// This matches the behavior of the main branch's mongodb/event_watcher.go:preprocessAndEnqueueEvent
func (r *Reconciler) PreprocessAndEnqueueEvent(ctx context.Context, event client.Event) error {
	// Unmarshal the full document
	var document map[string]any
	if err := event.UnmarshalDocument(&document); err != nil {
		return fmt.Errorf("failed to unmarshal event document: %w", err)
	}

	// Extract health event with status
	healthEventWithStatus := model.HealthEventWithStatus{}
	if err := unmarshalGenericEvent(document, &healthEventWithStatus); err != nil {
		return fmt.Errorf("failed to extract health event with status: %w", err)
	}

	nodeName := healthEventWithStatus.HealthEvent.NodeName
	nodeQuarantined := healthEventWithStatus.HealthEventStatus.NodeQuarantined

	traceID := tracing.TraceIDFromMetadata(healthEventWithStatus.HealthEvent.GetMetadata())
	parentSpanID := tracing.ParentSpanID(
		healthEventWithStatus.HealthEventStatus.SpanIds, tracing.ServiceFaultQuarantine)

	if parentSpanID == "" {
		parentSpanID = tracing.ParentSpanID(healthEventWithStatus.HealthEventStatus.SpanIds, tracing.ServicePlatformConnector)
	}

	ctx, enqueueSpan := tracing.StartSpanWithLinkFromTraceContext(
		ctx,
		traceID,
		parentSpanID,
		"node_drainer.enqueue_event",
	)

	defer enqueueSpan.End()

	documentID, err := utils.ExtractDocumentIDNative(document)
	if err != nil {
		return fmt.Errorf("failed to extract document ID: %w", err)
	}

	tracing.AddHealthEventStatusAttributes(
		enqueueSpan,
		healthEventWithStatus.HealthEventStatus,
		fmt.Sprintf("%v", documentID),
	)

	slog.DebugContext(ctx, "Preprocessing event", "node", nodeName, "nodeQuarantined", nodeQuarantined)

	// Skip if already in terminal state
	if healthEventWithStatus.HealthEventStatus.UserPodsEvictionStatus != nil &&
		isTerminalStatus(model.Status(healthEventWithStatus.HealthEventStatus.UserPodsEvictionStatus.Status)) {
		slog.DebugContext(ctx, "Skipping event - already in terminal state",
			"node", healthEventWithStatus.HealthEvent.NodeName,
			"status", healthEventWithStatus.HealthEventStatus.UserPodsEvictionStatus.Status)

		enqueueSpan.SetAttributes(
			attribute.String("node_drainer.reconciler.status", "skipped"),
			attribute.String("node_drainer.reconciler.skip.reason", "already in terminal state"),
			attribute.String("node_drainer.drain.result", healthEventWithStatus.HealthEventStatus.UserPodsEvictionStatus.Status),
		)

		return nil
	}

	status := (&healthEventWithStatus.HealthEventStatus.NodeQuarantined)
	// Handle cancellation logic (Cancelled/UnQuarantined events)
	if shouldSkip := r.handleEventCancellation(
		ctx, documentID, nodeName, (*model.Status)(status), healthEventWithStatus.CreatedAt); shouldSkip {
		slog.DebugContext(ctx, "Event skipped due to cancellation", "node", nodeName)

		enqueueSpan.SetAttributes(
			attribute.String("node_drainer.reconciler.skip.type", *status),
			attribute.String("node_drainer.reconciler.skip.reason", "Event skipped due to cancellation"),
		)

		return nil
	}

	return r.setInitialStatusAndEnqueue(ctx, document, documentID, nodeName)
}

// handleEventCancellation handles Cancelled and UnQuarantined events
// Returns true if the event should be skipped (not enqueued)
func (r *Reconciler) handleEventCancellation(
	ctx context.Context,
	documentID any,
	nodeName string,
	statusPtr *model.Status,
	eventCreatedAt time.Time,
) bool {
	if statusPtr == nil {
		return false
	}

	eventID := fmt.Sprintf("%v", documentID)

	slog.DebugContext(ctx, "Processing cancellation", "node", nodeName, "eventID", eventID, "status", *statusPtr)

	// Handle Cancelled events - mark specific event as cancelled
	if *statusPtr == model.Cancelled {
		slog.InfoContext(ctx, "Detected Cancelled event, marking event as cancelled",
			"node", nodeName,
			"eventID", eventID)
		r.HandleCancellation(ctx, eventID, nodeName, model.Cancelled)

		return true
	}

	// Handle UnQuarantined events - mark all in-progress events for node as cancelled
	if *statusPtr == model.UnQuarantined {
		slog.InfoContext(ctx, "Detected UnQuarantined event, marking all in-progress events for node as cancelled",
			"node", nodeName,
			"eventID", eventID)
		r.HandleCancellation(ctx, eventID, nodeName, model.UnQuarantined, eventCreatedAt)
	}

	return false
}

// setInitialStatusAndEnqueue sets the initial status to InProgress and enqueues the event
func (r *Reconciler) setInitialStatusAndEnqueue(ctx context.Context, document map[string]any,
	documentID any, nodeName string) error {
	ctx, span := tracing.StartSpan(ctx, "node_drainer.set_initial_status_and_enqueue")
	defer span.End()

	// Set initial status to StatusInProgress (idempotent - only updates if not already set)
	filter := map[string]any{
		fieldID: documentID,
		"healtheventstatus.userpodsevictionstatus.status": map[string]any{
			"$ne": string(model.StatusInProgress),
		},
	}

	update := map[string]any{
		opSet: map[string]any{
			"healtheventstatus.userpodsevictionstatus.status": string(model.StatusInProgress),
		},
	}

	result, err := r.databaseClient.UpdateDocument(ctx, filter, update)
	if err != nil {
		tracing.RecordError(span, err)
		span.SetAttributes(
			attribute.String("node_drainer.error.type", "initial_status_update_error"),
			attribute.String("node_drainer.error.message", err.Error()),
		)

		return fmt.Errorf("failed to update initial status: %w", err)
	}

	r.logStatusUpdateResult(ctx, result, nodeName, documentID)

	// Enqueue to the queue manager
	if err := r.queueManager.EnqueueEventGeneric(
		ctx, nodeName, datastore.Event(document), r.databaseClient, r.healthEventStore, documentID,
	); err != nil {
		tracing.RecordError(span, err)
		span.SetAttributes(
			attribute.String("node_drainer.error.type", "enqueue_error"),
			attribute.String("node_drainer.error.message", err.Error()),
		)

		return err
	}

	return nil
}

// logStatusUpdateResult logs the result of the status update
func (r *Reconciler) logStatusUpdateResult(
	ctx context.Context, result *client.UpdateResult, nodeName string, documentID any,
) {
	docID := fmt.Sprintf("%v", documentID)

	switch {
	case result.ModifiedCount > 0:
		slog.InfoContext(ctx, "Set initial eviction status to InProgress", "node", nodeName)
	case result.MatchedCount == 0:
		slog.WarnContext(ctx, "No document matched for status update",
			"node", nodeName, "documentID", docID)
	default:
		slog.DebugContext(ctx, "Status already set to InProgress",
			"node", nodeName, "documentID", docID)
	}
}

// isTerminalStatus checks if a status is terminal (processing should not continue)
func isTerminalStatus(status model.Status) bool {
	return status == model.StatusSucceeded ||
		status == model.StatusFailed ||
		status == model.Cancelled ||
		status == model.AlreadyDrained ||
		status == model.Stopped
}

// unmarshalGenericEvent converts a generic map to a specific struct using JSON marshaling
func unmarshalGenericEvent(event map[string]any, target any) error {
	jsonBytes, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("failed to marshal event to JSON: %w", err)
	}

	if err := json.Unmarshal(jsonBytes, target); err != nil {
		return fmt.Errorf("failed to unmarshal JSON to target type: %w", err)
	}

	return nil
}

func (r *Reconciler) ProcessEventGeneric(ctx context.Context,
	event datastore.Event, database queue.DataStore, healthEventStore datastore.HealthEventStore, nodeName string) error {
	start := time.Now()

	defer func() {
		metrics.EventHandlingDuration.Observe(time.Since(start).Seconds())
	}()

	healthEventWithStatus, err := r.parseHealthEventFromEvent(event, nodeName)
	if err != nil {
		_, span := tracing.StartSpan(ctx, "node_drainer.process_event")
		defer span.End()

		tracing.RecordError(span, err)
		span.SetAttributes(
			attribute.String("node_drainer.error.type", "parse_event_error"),
			attribute.String("node_drainer.error.message", err.Error()),
		)

		return err
	}

	eventID := utils.ExtractEventID(event)

	// The custom drain CR and the quarantine annotation entry of the event carry the record ID, not the id that the
	// producer set, so HealthEvent.Id holds the record ID here. fault-quarantine replaces the id the same way.
	if healthEventWithStatus.HealthEvent != nil {
		if docID, err := utils.ExtractDocumentID(event); err == nil {
			healthEventWithStatus.HealthEvent.Id = docID
		}
	}

	slog.DebugContext(ctx, "Processing event", "node", nodeName, "eventID", eventID)

	metrics.TotalEventsReceived.Inc()

	nodeQuarantinedStatus := healthEventWithStatus.HealthEventStatus.NodeQuarantined

	// An event whose node was found deleted finishes that cancellation. Unlike the ordinary
	// cancellation below, it does not read or write the node, which can be a new node that has the name.
	_, deletedNodeCancelPending := r.deletedNodeCancels.Load(eventID)

	if !deletedNodeCancelPending && r.isEventCancelled(eventID, nodeName, (*model.Status)(&nodeQuarantinedStatus),
		healthEventWithStatus.CreatedAt) {
		slog.InfoContext(ctx, "Event was cancelled, performing cleanup", "node", nodeName, "eventID", eventID)

		err := r.handleCancelledEvent(ctx, nodeName, &healthEventWithStatus, event, database, eventID)
		if err != nil {
			span := tracing.SpanFromContext(ctx)
			tracing.RecordError(span, err)
			span.SetAttributes(
				attribute.String("node_drainer.error.type", "handle_cancelled_event_error"),
				attribute.String("node_drainer.error.message", err.Error()),
			)
		}

		return err
	}

	r.markEventInProgress(ctx, eventID, nodeName, healthEventWithStatus.CreatedAt)

	actionResult, err := r.evaluateEvent(ctx, healthEventWithStatus, event, database, healthEventStore, nodeName)
	if err != nil {
		return err
	}

	slog.InfoContext(ctx, "Evaluated action for node",
		"node", nodeName,
		"action", actionResult.Action.String())

	err = r.executeAction(ctx, actionResult, healthEventWithStatus, event, database, eventID)
	if err != nil {
		if !errors.Is(err, queue.ErrDrainInProgress) {
			_, span := tracing.StartSpan(ctx, "node_drainer.execute_action")
			defer span.End()

			tracing.RecordError(span, err)
			span.SetAttributes(
				attribute.String("node_drainer.error.type", "execute_action_error"),
				attribute.String("node_drainer.error.message", err.Error()),
			)
		}
	}

	return err
}

// evaluateEvent returns the drain action for this pass. When the event has no drain decision,
// the evaluator stores the one it chooses through recordNewDrainDecision before it returns an
// action, so nothing drains before the store.
func (r *Reconciler) evaluateEvent(ctx context.Context, healthEvent model.HealthEventWithStatus,
	event datastore.Event, database queue.DataStore, healthEventStore datastore.HealthEventStore, nodeName string,
) (*evaluator.DrainActionResult, error) {
	if _, pending := r.deletedNodeCancels.Load(utils.ExtractEventID(event)); pending {
		slog.InfoContext(ctx, "Finishing the cancellation of an event whose node was deleted", "node", nodeName)

		return &evaluator.DrainActionResult{
			Action:      evaluator.ActionCancel,
			Status:      model.Cancelled,
			NodeDeleted: true,
		}, nil
	}

	recordDecision := func(ctx context.Context, decision *protos.DrainDecision) error {
		if err := r.recordNewDrainDecision(ctx, decision, event, database, nodeName); err != nil {
			return err
		}

		healthEvent.HealthEventStatus.DrainDecision = decision

		return nil
	}

	actionResult, err := r.evaluator.EvaluateEventWithDatabase(ctx, healthEvent, database, healthEventStore,
		recordDecision)
	if err == nil {
		return actionResult, nil
	}

	// recordNewDrainDecision counts its own failures, and a lost race is a requeue, not an error.
	if !errors.Is(err, evaluator.ErrDrainDecisionNotRecorded) {
		_, span := tracing.StartSpan(ctx, "node_drainer.evaluate_event")
		defer span.End()

		errorType := "evaluate_event_error"

		switch {
		case errors.Is(err, eventutil.ErrNoImpactedEntity):
			errorType = "impacted_entity_selection_error"
		case errors.Is(err, evaluator.ErrQuarantineSessionLookup):
			errorType = metrics.ErrorTypeQuarantineSessionLookup
		}

		metrics.ProcessingErrors.WithLabelValues(errorType, nodeName).Inc()
		tracing.RecordError(span, err)
		span.SetAttributes(
			attribute.String("node_drainer.error.type", errorType),
			attribute.String("node_drainer.error.message", err.Error()),
		)
	}

	return nil, fmt.Errorf("failed to evaluate event: %w", err)
}

// recordNewDrainDecision stores the method or the stop, the rule set, and the scope of a partial drain.
// A drain of the full node stores no scope.
// A failed write returns an error so the queue retries and nothing is drained or stopped yet.
// The update names only draindecision, so a remediation decision on the same event stays.
// The write matches only while draindecision is unset. During a rolling update two node-drainer
// pods can decide the same event with different config; the one that loses requeues and follows
// the stored decision on its next pass instead of overwriting it.
func (r *Reconciler) recordNewDrainDecision(ctx context.Context, decision *protos.DrainDecision,
	event datastore.Event, database queue.DataStore, nodeName string) error {
	if decision.GetMethod() == "" && !decision.GetStopped() {
		metrics.ProcessingErrors.WithLabelValues(metrics.ErrorTypeRecordDrainDecision, nodeName).Inc()

		return fmt.Errorf("drain decision for node %s has no method or stop to record", nodeName)
	}

	ctx, span := tracing.StartSpan(ctx, "node_drainer.record_drain_decision")
	defer span.End()

	documentID, err := utils.ExtractDocumentIDNative(event)
	if err != nil {
		metrics.ProcessingErrors.WithLabelValues(metrics.ErrorTypeRecordDrainDecision, nodeName).Inc()
		tracing.RecordError(span, err)
		span.SetAttributes(
			attribute.String("node_drainer.error.type", "extract_document_id_error"),
			attribute.String("node_drainer.error.message", err.Error()),
		)

		return fmt.Errorf("failed to extract document ID for drain decision: %w", err)
	}

	stored := storedDrainDecision(decision)

	filter := map[string]any{
		fieldID:          documentID,
		drainDecisionKey: nil,
	}
	update := map[string]any{opSet: map[string]any{
		drainDecisionKey: stored,
	}}

	result, err := database.UpdateDocument(ctx, filter, update)
	if err != nil {
		metrics.ProcessingErrors.WithLabelValues(metrics.ErrorTypeRecordDrainDecision, nodeName).Inc()
		tracing.RecordError(span, err)
		span.SetAttributes(
			attribute.String("node_drainer.error.type", metrics.ErrorTypeRecordDrainDecision),
			attribute.String("node_drainer.error.message", err.Error()),
		)

		return fmt.Errorf("failed to record drain decision for node %s: %w", nodeName, err)
	}

	if result == nil || result.MatchedCount == 0 {
		slog.WarnContext(ctx, "Drain decision already recorded by another writer, requeueing to follow it",
			"node", nodeName,
			"method", decision.GetMethod(),
			"stopped", decision.GetStopped(),
			"ruleSet", decision.GetRuleSet())
		span.SetAttributes(attribute.Bool("node_drainer.drain.decision_already_recorded", true))

		return fmt.Errorf("%w: drain decision for node %s already recorded, requeueing to follow it",
			queue.ErrDrainInProgress, nodeName)
	}

	slog.InfoContext(ctx, "Recorded drain decision",
		"node", nodeName,
		"method", decision.GetMethod(),
		"stopped", decision.GetStopped(),
		"ruleSet", decision.GetRuleSet(),
		"scopeEntityType", decision.GetScope().GetEntityType(),
		"scopeEntityValue", decision.GetScope().GetEntityValue())

	span.SetAttributes(
		attribute.String("node_drainer.drain.method", decision.GetMethod()),
		attribute.String("node_drainer.drain.ruleset", decision.GetRuleSet()),
	)

	return nil
}

// storedDrainDecision copies a proto decision into the store type, including a partial-drain scope.
func storedDrainDecision(decision *protos.DrainDecision) *datastore.DrainDecision {
	stored := &datastore.DrainDecision{
		RuleSet:    decision.GetRuleSet(),
		Method:     decision.GetMethod(),
		Stopped:    decision.GetStopped(),
		ReusedFrom: decision.GetReusedFrom(),
	}

	if scope := decision.GetScope(); scope != nil {
		stored.Scope = &datastore.Entity{EntityType: scope.GetEntityType(), EntityValue: scope.GetEntityValue()}
	}

	return stored
}

func (r *Reconciler) executeAction(ctx context.Context, action *evaluator.DrainActionResult,
	healthEvent model.HealthEventWithStatus, event datastore.Event, database queue.DataStore, eventID string) error {
	r.updateDrainSessionTracing(ctx, action, healthEvent)

	if isTerminalAction(action.Action) {
		return r.executeTerminalAction(ctx, action, healthEvent, event, database, eventID)
	}

	return r.executeDrainAction(ctx, action, healthEvent, event, database, eventID)
}

func isTerminalAction(action evaluator.DrainAction) bool {
	switch action {
	case evaluator.ActionSkip, evaluator.ActionMarkAlreadyDrained, evaluator.ActionUpdateStatus, evaluator.ActionCancel,
		evaluator.ActionStop:
		return true
	case evaluator.ActionWait, evaluator.ActionCreateCR, evaluator.ActionEvictImmediate, evaluator.ActionEvictWithTimeout,
		evaluator.ActionCheckCompletion:
		return false
	}

	return false
}

// executeCancel marks the event Cancelled. A deleted node's DrainRequest can no longer complete.
// It is deleted before the event turns terminal, so a failed or timed-out deletion is retried with
// the event, and the retry finishes this cancellation whatever node of the name exists by then.
func (r *Reconciler) executeCancel(ctx context.Context, action *evaluator.DrainActionResult,
	healthEvent model.HealthEventWithStatus, event datastore.Event, database queue.DataStore, eventID string) error {
	nodeName := healthEvent.HealthEvent.NodeName

	if action.NodeDeleted {
		r.deletedNodeCancels.Store(eventID, struct{}{})

		if err := r.DeleteCustomDrainCR(ctx, healthEvent, event); err != nil {
			return err
		}
	}

	if err := r.executeCancelStatus(ctx, healthEvent, event, database, action.Status); err != nil {
		return err
	}

	if action.NodeDeleted {
		r.deletedNodeCancels.Delete(eventID)

		// A newer event of the same node name, as for a replacement, keeps the node's drain.
		if !r.newerDrainInProgress(nodeName, healthEvent.CreatedAt) {
			r.queueManager.ClearNodeDraining(nodeName)
		}
	}

	return nil
}

func (r *Reconciler) executeTerminalAction(ctx context.Context, action *evaluator.DrainActionResult,
	healthEvent model.HealthEventWithStatus, event datastore.Event, database queue.DataStore, eventID string) error {
	nodeName := healthEvent.HealthEvent.NodeName

	switch action.Action {
	case evaluator.ActionSkip:
		r.clearEventStatus(eventID, nodeName)
		return r.executeSkip(ctx, nodeName, healthEvent, event, database)

	case evaluator.ActionMarkAlreadyDrained:
		return r.handleMarkAlreadyDrained(ctx, eventID, nodeName, healthEvent, event, database, action)

	case evaluator.ActionUpdateStatus:
		r.clearEventStatus(eventID, nodeName)
		return r.executeUpdateStatus(ctx, healthEvent, event, database, action.Status)

	case evaluator.ActionCancel:
		r.clearEventStatus(eventID, nodeName)
		return r.executeCancel(ctx, action, healthEvent, event, database, eventID)

	case evaluator.ActionStop:
		return r.executeStop(ctx, action, healthEvent, event, database, eventID)

	case evaluator.ActionWait, evaluator.ActionCreateCR, evaluator.ActionEvictImmediate, evaluator.ActionEvictWithTimeout,
		evaluator.ActionCheckCompletion:
		return fmt.Errorf("unknown action: %s", action.Action.String())
	}

	return fmt.Errorf("unknown action: %s", action.Action.String())
}

// executeStop carries out a stored stop and does not drain. The evaluator stores the stop before
// it returns ActionStop, so a lost decision race or a failed store never reaches the label. The
// label moves to drain-stopped only when it still says quarantined or drain-stopped. A failed
// label or status write leaves the event unfinished, and the retry restores the stored stop.
func (r *Reconciler) executeStop(ctx context.Context, action *evaluator.DrainActionResult,
	healthEvent model.HealthEventWithStatus, event datastore.Event, database queue.DataStore, eventID string) error {
	ctx, span := tracing.StartSpan(ctx, "node_drainer.execute_stop")
	defer span.End()

	nodeName := healthEvent.HealthEvent.NodeName

	if healthEvent.HealthEventStatus.UserPodsEvictionStatus == nil {
		slog.ErrorContext(ctx, "HealthEventStatus is missing UserPodsEvictionStatus",
			"node", nodeName)

		return fmt.Errorf("missing UserPodsEvictionStatus for node %s", nodeName)
	}

	if !healthEvent.HealthEventStatus.GetDrainDecision().GetStopped() {
		slog.ErrorContext(ctx, "Stop has no stored stop decision, not changing the node label",
			"node", nodeName)

		return fmt.Errorf("stop for node %s has no stored stop decision", nodeName)
	}

	if err := r.markDrainStopped(ctx, nodeName); err != nil {
		return err
	}

	podsEvictionStatus := healthEvent.HealthEventStatus.UserPodsEvictionStatus
	podsEvictionStatus.Status = string(model.Stopped)

	if err := r.updateNodeUserPodsEvictedStatus(ctx, database, event, healthEvent, podsEvictionStatus,
		nodeName, metrics.DrainStatusStopped, nil); err != nil {
		return err
	}

	r.clearEventStatus(eventID, nodeName)

	span.SetAttributes(
		attribute.String("node_drainer.drain.ruleset", action.DrainDecision.GetRuleSet()),
		attribute.Bool("node_drainer.drain.stopped", true),
	)

	return nil
}

// markDrainStopped sets the state label to drain-stopped when it is quarantined or already
// drain-stopped. Any other value stays as it is, so a drain that another event already started
// keeps its label. A deleted node has no label to move, and the event is still recorded Stopped.
func (r *Reconciler) markDrainStopped(ctx context.Context, nodeName string) error {
	nodeModified, err := r.Config.StateManager.UpdateNVSentinelStateNodeLabelIfMatch(ctx, nodeName,
		statemanager.DrainStoppedLabelValue,
		statemanager.QuarantinedLabelValue, statemanager.DrainStoppedLabelValue)
	if err == nil || apierrors.IsNotFound(err) {
		return nil
	}

	return reportLabelUpdateError(ctx, nodeName, statemanager.DrainStoppedLabelValue, nodeModified, err)
}

func (r *Reconciler) executeDrainAction(ctx context.Context, action *evaluator.DrainActionResult,
	healthEvent model.HealthEventWithStatus, event datastore.Event, database queue.DataStore, eventID string) error {
	nodeName := healthEvent.HealthEvent.NodeName

	switch action.Action {
	case evaluator.ActionWait:
		slog.InfoContext(ctx, "Waiting for node",
			"node", nodeName,
			"delay", action.WaitDelay)

		return fmt.Errorf("%w: waiting for retry delay: %v", queue.ErrDrainInProgress, action.WaitDelay)

	case evaluator.ActionCreateCR:
		r.updateNodeDrainStatus(ctx, nodeName, &healthEvent, true)
		return r.executeCustomDrain(ctx, action, healthEvent, event, database, action.PartialDrainEntity)

	case evaluator.ActionEvictImmediate:
		r.markBuiltInDrain(eventID, nodeName)
		r.updateNodeDrainStatus(ctx, nodeName, &healthEvent, true)

		return r.executeImmediateEviction(ctx, action, nodeName, action.PartialDrainEntity)

	case evaluator.ActionEvictWithTimeout:
		r.markBuiltInDrain(eventID, nodeName)
		r.updateNodeDrainStatus(ctx, nodeName, &healthEvent, true)

		slog.DebugContext(ctx, "Checking cancellation status before timeout eviction",
			"node", nodeName, "eventID", eventID)

		cancelled := func() bool {
			return r.isTimeoutEvictionCancelled(ctx, eventID, nodeName, healthEvent.CreatedAt)
		}

		return r.executeTimeoutEviction(ctx, action, nodeName, healthEvent.CreatedAt, cancelled,
			action.PartialDrainEntity)

	case evaluator.ActionCheckCompletion:
		slog.DebugContext(ctx, "Executing ActionCheckCompletion", "node", nodeName)
		r.markBuiltInDrain(eventID, nodeName)
		r.updateNodeDrainStatus(ctx, nodeName, &healthEvent, true)

		return r.executeCheckCompletion(ctx, action, nodeName, healthEvent.CreatedAt, action.PartialDrainEntity)

	case evaluator.ActionSkip, evaluator.ActionMarkAlreadyDrained, evaluator.ActionUpdateStatus, evaluator.ActionCancel,
		evaluator.ActionStop:
		return fmt.Errorf("unknown action: %s", action.Action.String())
	}

	return fmt.Errorf("unknown action: %s", action.Action.String())
}

func (r *Reconciler) updateDrainSessionTracing(
	ctx context.Context, action *evaluator.DrainActionResult, healthEvent model.HealthEventWithStatus,
) {
	ds := queue.DrainSessionFromContext(ctx)
	if ds == nil || ds.DrainSessionSpan == nil {
		return
	}

	r.setDrainScope(ds, action)
}

func (r *Reconciler) setDrainScope(ds *queue.DrainSession, action *evaluator.DrainActionResult) {
	if ds.ScopeSet {
		return
	}

	if action.PartialDrainEntity != nil {
		ds.DrainSessionSpan.SetAttributes(
			attribute.String("node_drainer.drain.scope", "partial"),
		)
	} else {
		ds.DrainSessionSpan.SetAttributes(
			attribute.String("node_drainer.drain.scope", "full"),
		)
	}

	ds.ScopeSet = true
}

func (r *Reconciler) handleMarkAlreadyDrained(ctx context.Context, eventID, nodeName string,
	healthEvent model.HealthEventWithStatus, event datastore.Event, database queue.DataStore,
	action *evaluator.DrainActionResult) error {
	// An event that recorded the built-in drain ends here when the completed drain of another event covers it. That
	// completed drain kept the node draining while this drain ran (see markDrainSucceeded), so this event moves the
	// label and ends the draining state now. The recorded method, unlike the tracked state of the event, is still
	// there when this pass is retried or node-drainer restarted.
	if len(action.DrainSucceededFrom) == 0 &&
		healthEvent.HealthEventStatus.GetDrainDecision().GetMethod() == model.DrainMethodBuiltIn {
		covered := *action
		covered.DrainSucceededFrom = builtInDrainCoveredFrom
		action = &covered
	}

	r.clearEventStatus(eventID, nodeName)

	err := r.executeMarkAlreadyDrained(ctx, healthEvent, event, database, action)
	if err == nil {
		r.deleteCustomDrainCRIfEnabled(ctx, healthEvent, event)
	}

	return err
}

func (r *Reconciler) executeSkip(ctx context.Context,
	nodeName string, healthEvent model.HealthEventWithStatus,
	event datastore.Event, database queue.DataStore) error {
	ctx, span := tracing.StartSpan(ctx, "node_drainer.execute_skip")
	defer span.End()

	slog.InfoContext(ctx, "Skipping event for node", "node", nodeName)

	if healthEvent.HealthEventStatus.NodeQuarantined == string(model.UnQuarantined) {
		if healthEvent.HealthEventStatus.UserPodsEvictionStatus == nil {
			slog.ErrorContext(ctx, "HealthEventStatus is missing UserPodsEvictionStatus",
				"node", nodeName)

			return errors.New("missing UserPodsEvictionStatus")
		}

		podsEvictionStatus := healthEvent.HealthEventStatus.UserPodsEvictionStatus
		podsEvictionStatus.Status = string(model.StatusSucceeded)

		if err := r.updateNodeUserPodsEvictedStatus(ctx, database, event, healthEvent,
			podsEvictionStatus, nodeName,
			metrics.DrainStatusCancelled, nil); err != nil {
			slog.ErrorContext(ctx, "Failed to update MongoDB status for unquarantined node",
				"node", nodeName,
				"error", err)
			tracing.RecordError(span, err)
			span.SetAttributes(
				attribute.String("node_drainer.error.type", "update_status_unquarantined_error"),
				attribute.String("node_drainer.error.message", err.Error()),
			)

			return fmt.Errorf("failed to update MongoDB status for node %s: %w", nodeName, err)
		}

		slog.InfoContext(ctx, "Updated MongoDB status for unquarantined node",
			"node", nodeName,
			"status", "succeeded")
	}

	r.updateNodeDrainStatus(ctx, nodeName, &healthEvent, false)

	return nil
}

// executeImmediateEviction applies the action's pod filter in each namespace and
// returns an error to requeue the event for eviction completion checks.
func (r *Reconciler) executeImmediateEviction(ctx context.Context, action *evaluator.DrainActionResult,
	nodeName string, partialDrainEntity *protos.Entity) error {
	for _, namespace := range action.Namespaces {
		if err := r.informers.EvictAllPodsInImmediateMode(ctx, namespace, nodeName, action.Timeout,
			partialDrainEntity, action.PodFilter); err != nil {
			metrics.ProcessingErrors.WithLabelValues("immediate_eviction_error", nodeName).Inc()

			span := tracing.SpanFromContext(ctx)
			tracing.RecordError(span, err)
			span.SetAttributes(
				attribute.String("node_drainer.error.type", "immediate_eviction_error"),
				attribute.String("node_drainer.error.message", err.Error()),
			)

			return fmt.Errorf("failed immediate eviction for namespace %s on node %s: %w", namespace, nodeName, err)
		}
	}

	return fmt.Errorf("%w: immediate eviction completed, requeuing for status verification", queue.ErrDrainInProgress)
}

// executeTimeoutEviction runs the filtered deadline-based drain, whose timeout starts at startedAt. It calls cancelled
// before DeletePodsAfterTimeout, and again when DeletePodsAfterTimeout returns an error. It returns nil when cancelled
// reports true. Otherwise, it returns an error that requeues the drain to verify completion.
func (r *Reconciler) executeTimeoutEviction(ctx context.Context, action *evaluator.DrainActionResult,
	nodeName string, startedAt time.Time, cancelled func() bool, partialDrainEntity *protos.Entity) error {
	span := tracing.SpanFromContext(ctx)
	timeoutMinutes := int(action.Timeout.Minutes())

	span.SetAttributes(
		attribute.Int("node_drainer.timeout_minutes", timeoutMinutes),
	)

	if cancelled() {
		return nil
	}

	// DeletePodsAfterTimeout reads only CreatedAt of the event.
	if err := r.informers.DeletePodsAfterTimeout(ctx, nodeName, action.Namespaces, timeoutMinutes,
		&model.HealthEventWithStatus{CreatedAt: startedAt}, partialDrainEntity, action.PodFilter); err != nil {
		if cancelled() {
			return nil
		}

		if errors.Is(err, queue.ErrDrainInProgress) {
			return err
		}

		metrics.ProcessingErrors.WithLabelValues("timeout_eviction_error", nodeName).Inc()
		tracing.RecordError(span, err)
		span.SetAttributes(
			attribute.String("node_drainer.error.type", "timeout_eviction_error"),
			attribute.String("node_drainer.error.message", err.Error()),
		)

		return fmt.Errorf("failed timeout eviction for node %s: %w", nodeName, err)
	}

	return fmt.Errorf("%w: timeout eviction initiated, requeuing for status verification", queue.ErrDrainInProgress)
}

func (r *Reconciler) isTimeoutEvictionCancelled(
	ctx context.Context, eventID, nodeName string, eventCreatedAt time.Time,
) bool {
	r.nodeEventsMapMu.Lock()
	trackedEvent, eventExists := r.nodeEventsMap[nodeName][eventID]
	cutoff, nodeCancelled := r.cancelledNodes[nodeName]
	r.nodeEventsMapMu.Unlock()

	if (eventExists && trackedEvent.status == model.Cancelled) ||
		(nodeCancelled && eventAtOrBeforeCutoff(eventCreatedAt, cutoff)) {
		slog.InfoContext(ctx, "Event cancelled, aborting timeout eviction",
			"node", nodeName, "eventID", eventID)

		return true
	}

	return false
}

// executeCheckCompletion observes the action's selected pods without evicting them.
// It requeues while pods remain and again after completion so the evaluator can update status.
func (r *Reconciler) executeCheckCompletion(ctx context.Context, action *evaluator.DrainActionResult,
	nodeName string, startedAt time.Time, partialDrainEntity *protos.Entity) error {
	span := tracing.SpanFromContext(ctx)

	allPodsComplete := true

	var remainingPods []string

	for _, namespace := range action.Namespaces {
		pods, err := r.informers.FindEvictablePodsInNamespaceAndNode(
			ctx, namespace, nodeName, partialDrainEntity, action.PodFilter)
		if err != nil {
			tracing.RecordError(span, err)
			span.SetAttributes(
				attribute.String("node_drainer.error.type", "failed_to_check_pods"),
				attribute.String("node_drainer.error.message", err.Error()),
			)

			return fmt.Errorf("failed to check pods in namespace %s on node %s: %w", namespace, nodeName, err)
		}

		if len(pods) > 0 {
			allPodsComplete = false

			for _, pod := range pods {
				remainingPods = append(remainingPods, fmt.Sprintf("%s/%s", namespace, pod.Name))
			}
		}
	}

	if !allPodsComplete {
		sort.Strings(remainingPods)

		message := fmt.Sprintf("Waiting for following pods to finish: %v", remainingPods)
		reason := "AwaitingPodCompletion"

		if err := r.informers.UpdateNodeEvent(ctx, nodeName, reason, message); err != nil {
			// Don't fail the whole operation just because event update failed
			slog.ErrorContext(ctx, "Failed to update node event",
				"node", nodeName,
				"error", err)
			tracing.RecordError(span, err)
			span.SetAttributes(
				attribute.String("node_drainer.error.type", "failed_to_update_node_event"),
				attribute.String("node_drainer.error.message", err.Error()),
			)
		}

		// Re-asserted every poll from startedAt, so this is the instant the wait began
		// no matter how many times the item has been requeued. Several events can be queued for
		// one node while it drains; the helper keeps the earliest event's time so a newer event's
		// polls cannot hide an older wait, and skips events that carry no creation time.
		metrics.RecordNodeDrainAwaitingCompletionEventTimestamp(nodeName, startedAt)

		slog.InfoContext(ctx, "Pods still running on node, requeuing for later check",
			"node", nodeName,
			"remainingPods", remainingPods)

		return fmt.Errorf("%w: waiting for pods to complete: %d pods remaining", queue.ErrDrainInProgress,
			len(remainingPods))
	}

	// Removed as soon as completion is observed, not left to ClearNodeDraining on a later pass:
	// this branch requeues for the status update, so the series would otherwise keep reporting a
	// wait for one more interval after the pods are already gone.
	metrics.NodeDrainAwaitingCompletionEventTimestamp.DeleteLabelValues(nodeName)

	slog.InfoContext(ctx, "All pods completed on node", "node", nodeName)

	return fmt.Errorf("%w: pod completion verified, requeuing for status update", queue.ErrDrainInProgress)
}

func (r *Reconciler) executeMarkAlreadyDrained(ctx context.Context,
	healthEvent model.HealthEventWithStatus, event datastore.Event, database queue.DataStore,
	action *evaluator.DrainActionResult) error {
	ctx, span := tracing.StartSpan(ctx, "node_drainer.execute_mark_already_drained")
	defer span.End()

	nodeName := healthEvent.HealthEvent.NodeName

	if healthEvent.HealthEventStatus.UserPodsEvictionStatus == nil {
		slog.ErrorContext(ctx, "HealthEventStatus is missing UserPodsEvictionStatus",
			"node", nodeName)

		return fmt.Errorf("missing UserPodsEvictionStatus for node %s", nodeName)
	}

	// The label moves before the status is stored, as in executeUpdateStatus: a failed write requeues the
	// event, while a stored AlreadyDrained status is terminal and would leave the label behind.
	if len(action.DrainSucceededFrom) > 0 {
		if err := r.markDrainSucceeded(ctx, nodeName, action.DrainSucceededFrom); err != nil {
			return err
		}
	}

	podsEvictionStatus := healthEvent.HealthEventStatus.UserPodsEvictionStatus
	podsEvictionStatus.Status = string(action.Status)

	// An event that already has a record keeps it. A new scope-only note is written with the status.
	var record *protos.DrainDecision
	if healthEvent.HealthEventStatus.GetDrainDecision() == nil {
		record = action.DrainDecision
	}

	return r.updateNodeUserPodsEvictedStatus(ctx, database, event, healthEvent, podsEvictionStatus,
		nodeName, metrics.DrainStatusSkipped, record)
}

// markDrainSucceeded moves the node state label to drain-succeeded when it reads one of the given values.
// A label another module has moved on, or removed, stays as it is. A deleted node has no label to move and
// nothing left to drain, so its event is still marked AlreadyDrained.
//
// Unlike the cancellation path, this does not check newerDrainInProgress. That check counts every processed
// event, including a later event that only waits on the completed CR, and such an event is marked covered once
// this one is drained, so it would never move the label. On the custom path a later event creates no CR of its
// own while this one exists. Only another event that runs the built-in drain keeps the node draining.
func (r *Reconciler) markDrainSucceeded(ctx context.Context, nodeName string,
	from []statemanager.NVSentinelStateLabelValue) error {
	// The custom drain and the built-in drain can run on the node at the same time when its labels change between
	// two events, because each event keeps the drain method it recorded. That built-in drain moves the label and
	// ends the draining state when it completes, or when its next pass finds it covered by this drain
	// (handleMarkAlreadyDrained).
	if r.builtInDrainInProgress(nodeName) {
		slog.InfoContext(ctx, "A built-in drain of the node is in progress, keeping its draining state",
			"node", nodeName)

		return nil
	}

	nodeModified, err := r.Config.StateManager.UpdateNVSentinelStateNodeLabelIfMatch(ctx, nodeName,
		statemanager.DrainSucceededLabelValue, from...)
	if err != nil && !apierrors.IsNotFound(err) {
		if reportErr := reportLabelUpdateError(ctx, nodeName, statemanager.DrainSucceededLabelValue,
			nodeModified, err); reportErr != nil {
			return reportErr
		}
	}

	// A result that may replace draining comes from a completed drain, so the node leaves the draining state
	// whether or not the label moved.
	if slices.Contains(from, statemanager.DrainingLabelValue) {
		r.queueManager.ClearNodeDraining(nodeName)
	}

	return nil
}

// reportLabelUpdateError logs, counts and traces a failed write of the node state label.
// An error after the label was written reports an unexpected transition, as in executeUpdateStatus,
// so it returns nil and the event goes on. Only a write that did not land returns an error to retry.
func reportLabelUpdateError(ctx context.Context, nodeName string, label statemanager.NVSentinelStateLabelValue,
	nodeModified bool, err error) error {
	slog.ErrorContext(ctx, "Failed to update node label",
		"label", label,
		"node", nodeName,
		"nodeModified", nodeModified,
		"error", err)
	metrics.ProcessingErrors.WithLabelValues("label_update_error", nodeName).Inc()

	span := tracing.SpanFromContext(ctx)
	tracing.RecordError(span, err)
	span.SetAttributes(
		attribute.String("node_drainer.error.type", "label_update_error"),
		attribute.String("node_drainer.error.message", err.Error()),
	)

	if nodeModified {
		return nil
	}

	return fmt.Errorf("failed to update node %s label to %s: %w", nodeName, label, err)
}

func (r *Reconciler) executeCancelStatus(ctx context.Context,
	healthEvent model.HealthEventWithStatus, event datastore.Event, database queue.DataStore, status model.Status) error {
	ctx, span := tracing.StartSpan(ctx, "node_drainer.execute_cancel_status")
	defer span.End()

	nodeName := healthEvent.HealthEvent.NodeName

	if healthEvent.HealthEventStatus.UserPodsEvictionStatus == nil {
		slog.ErrorContext(ctx, "HealthEventStatus is missing UserPodsEvictionStatus",
			"node", nodeName)

		return errors.New("missing UserPodsEvictionStatus")
	}

	podsEvictionStatus := healthEvent.HealthEventStatus.UserPodsEvictionStatus
	podsEvictionStatus.Status = string(status)

	if err := r.updateNodeUserPodsEvictedStatus(ctx, database, event, healthEvent, podsEvictionStatus,
		nodeName, metrics.DrainStatusCancelled, nil); err != nil {
		tracing.RecordError(span, err)
		span.SetAttributes(
			attribute.String("node_drainer.error.type", "update_cancel_status_error"),
			attribute.String("node_drainer.error.message", err.Error()),
		)

		return fmt.Errorf("failed to update cancelled status for node %s: %w", nodeName, err)
	}

	metrics.CancelledEvent.WithLabelValues(nodeName, healthEvent.HealthEvent.CheckName).Inc()

	return nil
}

func (r *Reconciler) executeUpdateStatus(ctx context.Context, healthEvent model.HealthEventWithStatus,
	event datastore.Event, database queue.DataStore, status model.Status) error {
	ctx, span := tracing.StartSpan(ctx, "node_drainer.execute_update_status")
	defer span.End()

	nodeName := healthEvent.HealthEvent.NodeName

	if healthEvent.HealthEventStatus.UserPodsEvictionStatus == nil {
		slog.ErrorContext(ctx, "HealthEventStatus is missing UserPodsEvictionStatus",
			"node", nodeName)

		return errors.New("missing UserPodsEvictionStatus")
	}

	podsEvictionStatus := healthEvent.HealthEventStatus.UserPodsEvictionStatus
	podsEvictionStatus.Status = string(status) // expect StatusSucceeded or StatusFailed

	terminalDrainLabelValue := statemanager.DrainSucceededLabelValue
	if status == model.StatusFailed {
		terminalDrainLabelValue = statemanager.DrainFailedLabelValue
	}

	nodeLabelModified, err := r.Config.StateManager.UpdateNVSentinelStateNodeLabel(ctx,
		nodeName, terminalDrainLabelValue, false)
	if err != nil {
		slog.ErrorContext(ctx, "Failed to update node label",
			"label", terminalDrainLabelValue,
			"node", nodeName,
			"error", err)
		metrics.ProcessingErrors.WithLabelValues("label_update_error", nodeName).Inc()
		tracing.RecordError(span, err)
		span.SetAttributes(
			attribute.String("node_drainer.error.type", "label_update_error"),
			attribute.String("node_drainer.error.message", err.Error()),
		)

		if !nodeLabelModified {
			return fmt.Errorf("failed to update node %s label to %s: %w", nodeName, terminalDrainLabelValue, err)
		}

		// The validation error is returned after the label is written, so the node label is
		// terminal even though ClearNodeDraining was skipped above. Drop the waiting series
		// here rather than leave a false wait behind.
		metrics.NodeDrainAwaitingCompletionEventTimestamp.DeleteLabelValues(nodeName)
	} else {
		r.queueManager.ClearNodeDraining(nodeName)
	}

	return r.updateNodeUserPodsEvictedStatus(ctx, database, event, healthEvent, podsEvictionStatus,
		nodeName, metrics.DrainStatusDrained, nil)
}

func (r *Reconciler) updateNodeDrainStatus(ctx context.Context,
	nodeName string, healthEvent *model.HealthEventWithStatus, isDraining bool) {
	if healthEvent.HealthEventStatus.NodeQuarantined == string(model.UnQuarantined) {
		ctx, span := tracing.StartSpan(ctx, "node_drainer.update_node_drain_status")
		span.SetAttributes(attribute.String("node_drainer.k8s.action", "remove_draining_label"))

		_, err := r.Config.StateManager.UpdateNVSentinelStateNodeLabel(ctx,
			nodeName, statemanager.DrainingLabelValue, true)
		if err != nil {
			slog.ErrorContext(ctx, "Failed to remove draining label for unquarantined node",
				"node", nodeName,
				"error", err)
			tracing.RecordError(span, err)
			span.SetAttributes(
				attribute.String("node_drainer.error.type", "update_nvsentinel_state_label"),
				attribute.String("node_drainer.error.message", err.Error()),
			)

			// The unquarantine ends the wait whether or not the label removal lands, and the
			// caller returns without requeueing, so the removal is never retried. Drop the
			// waiting series here rather than leave a false wait behind.
			metrics.NodeDrainAwaitingCompletionEventTimestamp.DeleteLabelValues(nodeName)
		} else {
			r.queueManager.ClearNodeDraining(nodeName)
		}

		span.End()

		return
	}

	if isDraining {
		r.setNodeDraining(ctx, nodeName)
	}
}

// setNodeDraining sets the node state label to draining. When the write succeeds, it also marks the node as draining
// in the queue. The queue then puts later events of the node in the low lane. It reports whether the label holds
// draining after the call. That is also true for a write that landed and then returned the error of an unexpected
// state transition.
func (r *Reconciler) setNodeDraining(ctx context.Context, nodeName string) bool {
	modified, err := r.Config.StateManager.UpdateNVSentinelStateNodeLabel(ctx,
		nodeName, statemanager.DrainingLabelValue, false)
	if err != nil {
		_, span := tracing.StartSpan(ctx, "node_drainer.update_node_drain_status")
		slog.ErrorContext(ctx, "Failed to update node label to draining",
			"node", nodeName,
			"error", err)
		metrics.ProcessingErrors.WithLabelValues("label_update_error", nodeName).Inc()
		tracing.RecordError(span, err)
		span.SetAttributes(
			attribute.String("node_drainer.error.type", "update_nvsentinel_state_label"),
			attribute.String("node_drainer.error.message", err.Error()),
		)
		span.End()

		return modified
	}

	r.queueManager.MarkNodeDraining(nodeName)

	return true
}

func (r *Reconciler) updateNodeUserPodsEvictedStatus(ctx context.Context, database queue.DataStore,
	event datastore.Event, healthEvent model.HealthEventWithStatus, userPodsEvictionStatus *protos.OperationStatus,
	nodeName string, drainStatus string, record *protos.DrainDecision) error {
	ctx, span := tracing.StartSpan(ctx, "node_drainer.update_user_pods_eviction_status")
	defer span.End()
	// Extract the document ID (preserving native type for MongoDB)
	documentID, err := utils.ExtractDocumentIDNative(event)
	if err != nil {
		tracing.RecordError(span, err)
		span.SetAttributes(
			attribute.String("node_drainer.error.type", "extract_document_id_error"),
			attribute.String("node_drainer.error.message", err.Error()),
		)

		return fmt.Errorf("failed to extract document ID: %w", err)
	}

	// Explicitly construct the eviction status map, always setting all fields
	evictionStatusMap := map[string]any{
		"status":  userPodsEvictionStatus.GetStatus(),
		"message": userPodsEvictionStatus.GetMessage(),
	}

	updateFields := map[string]any{
		"healtheventstatus.userpodsevictionstatus":                evictionStatusMap,
		"healtheventstatus.spanids." + tracing.ServiceNodeDrainer: tracing.SpanIDFromSpan(tracing.SpanFromContext(ctx)),
	}

	// Set DrainFinishTimestamp when drain completes successfully
	if userPodsEvictionStatus.Status == string(model.StatusSucceeded) ||
		userPodsEvictionStatus.Status == string(model.AlreadyDrained) {
		updateFields["healtheventstatus.drainfinishtimestamp"] = timestamppb.Now()
	}

	filter := map[string]any{fieldID: documentID}

	err = writeUserPodsEvictionStatus(ctx, database, filter, updateFields, record, nodeName)
	if errors.Is(err, errDrainDecisionAlreadyRecorded) {
		return err
	}

	if err != nil {
		metrics.ProcessingErrors.WithLabelValues("update_status_error", nodeName).Inc()
		tracing.RecordError(span, err)
		span.SetAttributes(
			attribute.String("node_drainer.error.type", "update_status_error"),
			attribute.String("node_drainer.error.message", err.Error()),
		)

		return fmt.Errorf("error updating document with ID: %v, error: %w", documentID, err)
	}

	r.observeEvictionDurationIfSucceeded(ctx, event, userPodsEvictionStatus)

	span.SetAttributes(
		attribute.String("node_drainer.user_pods_eviction_status", string(userPodsEvictionStatus.Status)),
	)

	metricDecision := record
	if metricDecision == nil {
		metricDecision = healthEvent.HealthEventStatus.GetDrainDecision()
	}

	drainScope, partialEntity := evaluator.ScopeForEvent(metricDecision, healthEvent.HealthEvent,
		r.Config.TomlConfig.PartialDrainEnabled, r.Config.TomlConfig.PartialRemediationEntityTypes)

	slog.InfoContext(ctx, "Health event status has been updated",
		"documentID", documentID,
		"evictionStatus", userPodsEvictionStatus.Status,
		"drainScope", drainScope)
	metrics.EventsProcessed.WithLabelValues(drainStatus, nodeName, string(drainScope)).Inc()

	if partialEntity != nil && drainStatus != metrics.DrainStatusStopped {
		metrics.RecordPartialDrain(nodeName, partialEntity.GetEntityType(), partialEntity.GetEntityValue())
	}

	return nil
}

// writeUserPodsEvictionStatus stores the eviction status and, when record is set, the drain
// decision in one update. The decision matches only while none is stored.
func writeUserPodsEvictionStatus(ctx context.Context, database queue.DataStore, filter, updateFields map[string]any,
	record *protos.DrainDecision, nodeName string) error {
	addNewDrainDecision(filter, updateFields, record)

	result, err := database.UpdateDocument(ctx, filter, map[string]any{opSet: updateFields})
	if err != nil {
		return err
	}

	if !drainDecisionLostRace(record, result) {
		return nil
	}

	slog.WarnContext(ctx, "Drain decision already recorded by another writer, requeueing to follow it",
		"node", nodeName,
		"scopeEntityType", record.GetScope().GetEntityType(),
		"scopeEntityValue", record.GetScope().GetEntityValue())

	return fmt.Errorf("drain decision for node %s already recorded, requeueing to follow it: %w",
		nodeName, errDrainDecisionAlreadyRecorded)
}

// addNewDrainDecision adds a compare-and-set drain decision to the status update.
// A nil record leaves the update as a status write only.
func addNewDrainDecision(filter, updateFields map[string]any, record *protos.DrainDecision) {
	if record == nil {
		return
	}

	filter[drainDecisionKey] = nil
	updateFields[drainDecisionKey] = storedDrainDecision(record)
}

// drainDecisionLostRace reports that the decision write matched no document.
// That happens when another writer stored a decision first.
func drainDecisionLostRace(record *protos.DrainDecision, result *client.UpdateResult) bool {
	if record == nil {
		return false
	}

	return result == nil || result.MatchedCount == 0
}

// observeEvictionDurationIfSucceeded observes eviction duration metric if status is succeeded and timestamp is present
func (r *Reconciler) observeEvictionDurationIfSucceeded(ctx context.Context, event datastore.Event,
	userPodsEvictionStatus *protos.OperationStatus) {
	if userPodsEvictionStatus.Status != string(model.StatusSucceeded) {
		return
	}

	healthEvent, parseErr := eventutil.ParseHealthEventFromEvent(event)
	if parseErr != nil || healthEvent.HealthEventStatus.QuarantineFinishTimestamp == nil {
		return
	}

	evictionDuration := time.Since(healthEvent.HealthEventStatus.QuarantineFinishTimestamp.AsTime()).Seconds()
	slog.InfoContext(ctx, "Node drainer evictionDuration is", "evictionDuration", evictionDuration)

	if evictionDuration > 0 {
		metrics.PodEvictionDuration.Observe(evictionDuration)
	}
}

// parseHealthEventFromEvent extracts and parses health event from a document
// The event parameter is already the fullDocument extracted from the change stream
func (r *Reconciler) parseHealthEventFromEvent(event datastore.Event,
	nodeName string) (model.HealthEventWithStatus, error) {
	// Use the shared parsing utility
	healthEventWithStatus, err := eventutil.ParseHealthEventFromEvent(event)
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
			errorLabel = "unmarshal_error"
		}

		metrics.ProcessingErrors.WithLabelValues(errorLabel, nodeName).Inc()

		return healthEventWithStatus, err
	}

	return healthEventWithStatus, nil
}

// HandleCancellation processes a cancellation status for a specific event or node.
// For Cancelled status, it marks the specific event as cancelled.
// For UnQuarantined status, it sets a node-level cancellation flag affecting all events.
// Other known statuses are logged and ignored; unknown statuses trigger a warning.
func (r *Reconciler) HandleCancellation(
	ctx context.Context, eventID string, nodeName string, status model.Status, eventCreatedAt ...time.Time,
) {
	r.nodeEventsMapMu.Lock()
	defer r.nodeEventsMapMu.Unlock()

	slog.DebugContext(ctx, "HandleCancellation called", "node", nodeName, "eventID", eventID, "status", status)

	switch status {
	case model.Cancelled:
		r.markSpecificEventCancelledLocked(eventID, nodeName)
		slog.InfoContext(ctx, "Marked specific event as cancelled", "node", nodeName, "eventID", eventID)
	case model.UnQuarantined:
		r.handleUnQuarantinedCancellationLocked(ctx, eventID, nodeName, eventCreatedAt...)
	case model.StatusNotStarted, model.StatusInProgress, model.StatusFailed,
		model.StatusSucceeded, model.AlreadyDrained, model.Stopped, model.Quarantined,
		model.AlreadyQuarantined:
		slog.DebugContext(ctx, "No cancellation action required for status", "node", nodeName, "status", status)
	default:
		slog.WarnContext(ctx, "Unknown cancellation status", "node", nodeName, "eventID", eventID, "status", status)
	}

	slog.DebugContext(ctx, "Cancellation processed", "node", nodeName, "eventID", eventID)
}

func (r *Reconciler) markSpecificEventCancelledLocked(eventID string, nodeName string) {
	if r.nodeEventsMap[nodeName] == nil {
		r.nodeEventsMap[nodeName] = make(eventStatusMap)
	}

	r.nodeEventsMap[nodeName][eventID] = eventStatus{status: model.Cancelled}
}

func (r *Reconciler) handleUnQuarantinedCancellationLocked(
	ctx context.Context, eventID string, nodeName string, eventCreatedAt ...time.Time,
) {
	cutoff := cancellationCutoffFrom(eventCreatedAt...)
	r.cancelledNodes[nodeName] = cutoff
	slog.InfoContext(ctx, "Marked node as cancelled", "node", nodeName, "cutoff", cutoff.createdAt)

	r.cancelTrackedEventsAtOrBeforeCutoffLocked(ctx, nodeName, cutoff)
}

func cancellationCutoffFrom(eventCreatedAt ...time.Time) cancellationCutoff {
	cutoff := cancellationCutoff{createdAt: time.Now().UTC()}
	if len(eventCreatedAt) > 0 && !eventCreatedAt[0].IsZero() {
		cutoff.createdAt = eventCreatedAt[0]
	}

	return cutoff
}

func (r *Reconciler) cancelTrackedEventsAtOrBeforeCutoffLocked(
	ctx context.Context, nodeName string, cutoff cancellationCutoff,
) {
	eventsMap, exists := r.nodeEventsMap[nodeName]
	if !exists {
		return
	}

	for evtID, trackedEvent := range eventsMap {
		if !eventAtOrBeforeCutoff(trackedEvent.createdAt, cutoff) {
			continue
		}

		eventsMap[evtID] = eventStatus{status: model.Cancelled, createdAt: trackedEvent.createdAt}
		slog.InfoContext(ctx, "Marked event as cancelled for node", "node", nodeName, "eventID", evtID)
	}
}

func (r *Reconciler) isEventCancelled(
	eventID string, nodeName string, nodeQuarantinedStatus *model.Status, eventCreatedAt time.Time,
) bool {
	r.nodeEventsMapMu.Lock()
	defer r.nodeEventsMapMu.Unlock()

	// An event that fault-quarantine marked Cancelled in the datastore is cancelled. The
	// cancellation in memory is lost at a restart, and the startup scan then queues the event
	// with its stored Cancelled status. The worker also reads the event again before each
	// pass, so a queued event whose memory mark was cleared still stops here.
	if nodeQuarantinedStatus != nil && *nodeQuarantinedStatus == model.Cancelled {
		r.trackCancelledEventLocked(eventID, nodeName, eventCreatedAt)

		return true
	}

	// Don't apply node-level cancellation to UnQuarantined events themselves.
	// UnQuarantined events must process normally to set userpodsevictionstatus=Succeeded
	// so that FR can process them and clear remediation annotations.
	isUnQuarantinedEvent := nodeQuarantinedStatus != nil && *nodeQuarantinedStatus == model.UnQuarantined
	cutoff, nodeCancelled := r.cancelledNodes[nodeName]

	// Check node-level cancellation flag for non-UnQuarantined events
	// (handles race condition where UnQuarantined arrives before Quarantined events are processed)
	if !isUnQuarantinedEvent && nodeCancelled && eventAtOrBeforeCutoff(eventCreatedAt, cutoff) {
		r.trackCancelledEventLocked(eventID, nodeName, eventCreatedAt)

		return true
	}

	// Check if this specific event is marked as cancelled
	eventsMap, exists := r.nodeEventsMap[nodeName]
	if !exists {
		return false
	}

	trackedEvent, eventExists := eventsMap[eventID]

	return eventExists && trackedEvent.status == model.Cancelled
}

// trackCancelledEventLocked makes sure a cancelled event is tracked, so clearEventStatus can
// clean up the flag. The caller holds nodeEventsMapMu.
func (r *Reconciler) trackCancelledEventLocked(eventID string, nodeName string, eventCreatedAt time.Time) {
	eventsMap, exists := r.nodeEventsMap[nodeName]
	if !exists {
		eventsMap = make(eventStatusMap)
		r.nodeEventsMap[nodeName] = eventsMap
	}

	if _, ok := eventsMap[eventID]; !ok {
		eventsMap[eventID] = eventStatus{status: model.Cancelled, createdAt: eventCreatedAt}
	}
}

// newerDrainInProgress reports whether an event created after the given time is in progress on
// the node.
func (r *Reconciler) newerDrainInProgress(nodeName string, eventCreatedAt time.Time) bool {
	r.nodeEventsMapMu.Lock()
	defer r.nodeEventsMapMu.Unlock()

	for _, trackedEvent := range r.nodeEventsMap[nodeName] {
		if trackedEvent.status == model.StatusInProgress && trackedEvent.createdAt.After(eventCreatedAt) {
			return true
		}
	}

	return false
}

func eventAtOrBeforeCutoff(eventCreatedAt time.Time, cutoff cancellationCutoff) bool {
	if eventCreatedAt.IsZero() || cutoff.createdAt.IsZero() {
		return true
	}

	return !eventCreatedAt.After(cutoff.createdAt)
}

func (r *Reconciler) markEventInProgress(
	ctx context.Context, eventID string, nodeName string, eventCreatedAt time.Time,
) {
	r.nodeEventsMapMu.Lock()
	defer r.nodeEventsMapMu.Unlock()

	if r.nodeEventsMap[nodeName] == nil {
		r.nodeEventsMap[nodeName] = make(eventStatusMap)
	}

	r.nodeEventsMap[nodeName][eventID] = eventStatus{
		status:       model.StatusInProgress,
		createdAt:    eventCreatedAt,
		builtInDrain: r.nodeEventsMap[nodeName][eventID].builtInDrain,
	}

	slog.DebugContext(ctx, "Event marked as in progress", "node", nodeName, "eventID", eventID)
}

// markBuiltInDrain records that the tracked event drains the node with the built-in drain.
func (r *Reconciler) markBuiltInDrain(eventID string, nodeName string) {
	r.nodeEventsMapMu.Lock()
	defer r.nodeEventsMapMu.Unlock()

	if trackedEvent, exists := r.nodeEventsMap[nodeName][eventID]; exists {
		trackedEvent.builtInDrain = true
		r.nodeEventsMap[nodeName][eventID] = trackedEvent
	}
}

// builtInDrainInProgress reports whether an event in progress drains the node with the built-in drain.
func (r *Reconciler) builtInDrainInProgress(nodeName string) bool {
	r.nodeEventsMapMu.Lock()
	defer r.nodeEventsMapMu.Unlock()

	for _, trackedEvent := range r.nodeEventsMap[nodeName] {
		if trackedEvent.status == model.StatusInProgress && trackedEvent.builtInDrain {
			return true
		}
	}

	return false
}

func (r *Reconciler) clearEventStatus(eventID string, nodeName string) {
	r.nodeEventsMapMu.Lock()
	defer r.nodeEventsMapMu.Unlock()

	eventsMap, exists := r.nodeEventsMap[nodeName]
	if !exists {
		return
	}

	delete(eventsMap, eventID)

	// Clean up the node entry when no events remain. The cancellation cutoff is
	// intentionally retained: nodeEventsMap only tracks events that have reached
	// processing, so an older pre-cutoff event may still be queued but untracked.
	// Fresh events are protected by the cutoff timestamp comparison.
	if len(eventsMap) == 0 {
		delete(r.nodeEventsMap, nodeName)
	}
}

func (r *Reconciler) handleCancelledEvent(ctx context.Context, nodeName string,
	healthEvent *model.HealthEventWithStatus, event datastore.Event, database queue.DataStore,
	eventID string) error {
	ctx, span := tracing.StartSpan(ctx, "node_drainer.handle_cancelled_event")
	defer span.End()

	r.clearEventStatus(eventID, nodeName)

	if healthEvent.HealthEventStatus.UserPodsEvictionStatus == nil {
		slog.ErrorContext(ctx, "HealthEventStatus is missing UserPodsEvictionStatus",
			"node", nodeName)

		return errors.New("missing UserPodsEvictionStatus")
	}

	if err := r.DeleteCustomDrainCR(ctx, *healthEvent, event); err != nil {
		return err
	}

	podsEvictionStatus := healthEvent.HealthEventStatus.UserPodsEvictionStatus
	podsEvictionStatus.Status = string(model.Cancelled)

	if err := r.updateNodeUserPodsEvictedStatus(ctx, database, event, *healthEvent,
		podsEvictionStatus, nodeName,
		metrics.DrainStatusCancelled, nil); err != nil {
		slog.ErrorContext(ctx, "Failed to update MongoDB status for cancelled event",
			"node", nodeName,
			"error", err)
		tracing.RecordError(span, err)
		span.SetAttributes(
			attribute.String("node_drainer.error.type", "update_cancelled_status_error"),
			attribute.String("node_drainer.error.message", err.Error()),
		)

		return fmt.Errorf("failed to update MongoDB status for cancelled event on node %s: %w", nodeName, err)
	}

	// The draining label and state belong to the node, not to one event. A newer event that is
	// still draining the node keeps them, so only its own completion or cancellation clears them.
	if r.newerDrainInProgress(nodeName, healthEvent.CreatedAt) {
		slog.InfoContext(ctx, "A newer drain of the node is in progress, keeping its draining label",
			"node", nodeName, "eventID", eventID)
	} else if err := r.removeEndedDrainLabel(ctx, nodeName, healthEvent.HealthEvent.GetId()); err != nil {
		slog.ErrorContext(ctx, "Failed to remove draining label for cancelled event",
			"node", nodeName,
			"error", err)
		span.SetAttributes(
			attribute.String("node_drainer.error.type", "remove_draining_label_error"),
			attribute.String("node_drainer.error.message", err.Error()),
		)
		tracing.RecordError(span, err)

		// The cancelled status is already persisted and this event is not requeued, so the
		// label removal is never retried. Drop the waiting series here rather than leave a
		// false wait behind.
		metrics.NodeDrainAwaitingCompletionEventTimestamp.DeleteLabelValues(nodeName)
	} else {
		r.queueManager.ClearNodeDraining(nodeName)
	}

	metrics.CancelledEvent.WithLabelValues(nodeName, healthEvent.HealthEvent.CheckName).Inc()
	slog.InfoContext(ctx, "Successfully cleaned up cancelled event", "node", nodeName, "eventID", eventID)

	return nil
}

// removeEndedDrainLabel removes the state label that node-drainer left on the node of a cancelled event. Only a value
// of node-drainer is removed, as in removeDrainLabel. The label stays when the quarantine annotation of the node does
// not list the event: after a failed deletion of the DrainRequest, the cancellation can end when fault-quarantine has
// quarantined the node again and that quarantine has stopped or completed its drain, and the label is then its label.
func (r *Reconciler) removeEndedDrainLabel(ctx context.Context, nodeName, eventID string) error {
	omitted, err := r.quarantineOmitsEvent(ctx, nodeName, eventID)
	if err != nil {
		return err
	}

	if omitted {
		slog.InfoContext(ctx, "The quarantine annotation does not list the cancelled event, keeping the state label",
			"node", nodeName, "eventID", eventID)

		return nil
	}

	_, err = r.Config.StateManager.RemoveNVSentinelStateNodeLabelIfMatch(ctx, nodeName,
		statemanager.DrainingLabelValue, statemanager.DrainSucceededLabelValue, statemanager.DrainFailedLabelValue,
		statemanager.DrainStoppedLabelValue)

	return err
}

// quarantineOmitsEvent reports whether the node has a quarantine annotation that does not list the event.
// fault-quarantine removes the annotation when a quarantine ends, so the annotation is then of a later quarantine. The
// annotation also omits an event that repeats a fault it holds, and a manual uncordon or untaint cancels the events
// before it cleans the node. The label of such an event stays until that cleanup, which removes the annotation and the
// state label in one update.
//
// The annotation is read from the API server, because the cache can lag the write of fault-quarantine. The one worker
// of the queue writes every label value of node-drainer, so the label cannot get such a value between this read and
// the removal.
func (r *Reconciler) quarantineOmitsEvent(ctx context.Context, nodeName, eventID string) (bool, error) {
	node, err := r.informers.GetLiveNode(ctx, nodeName)
	if err != nil {
		return false, err
	}

	raw, quarantined := node.Annotations[common.QuarantineHealthEventAnnotationKey]
	if !quarantined {
		return false, nil
	}

	var held healthEventsAnnotation.HealthEventsAnnotationMap
	if err := held.UnmarshalJSON([]byte(raw)); err != nil {
		return false, fmt.Errorf("failed to unmarshal quarantine annotation for node %s: %w", nodeName, err)
	}

	for _, heldEvent := range held.Events {
		if heldEvent.GetId() == eventID {
			return false, nil
		}
	}

	return true, nil
}

func (r *Reconciler) executeCustomDrain(ctx context.Context, action *evaluator.DrainActionResult,
	healthEvent model.HealthEventWithStatus, event datastore.Event, database queue.DataStore,
	partialDrainEntity *protos.Entity) error {
	ctx, span := tracing.StartSpan(ctx, "node_drainer.execute_custom_drain")
	defer span.End()

	nodeName := healthEvent.HealthEvent.NodeName

	eventID, err := utils.ExtractDocumentID(event)
	if err != nil {
		return fmt.Errorf("failed to extract document ID for custom drain: %w", err)
	}

	podsToDrain, err := r.podsToDrain(ctx, action.Namespaces, nodeName, partialDrainEntity)
	if err != nil {
		return err
	}

	templateData := customdrain.TemplateData{
		HealthEvent: healthEvent.HealthEvent,
		EventID:     eventID,
		PodsToDrain: podsToDrain,
	}

	crName, err := r.customDrainClient.CreateDrainCR(ctx, templateData)
	if err != nil {
		tracing.RecordError(span, err)
		span.SetAttributes(
			attribute.String("node_drainer.error.type", "custom_drain_cr_creation_error"),
			attribute.String("node_drainer.error.message", err.Error()),
		)

		return r.handleCustomDrainCRCreationError(ctx, err, nodeName, healthEvent, event, database)
	}

	slog.InfoContext(ctx, "Created custom drain CR",
		"node", nodeName,
		"crName", crName,
		"dryRun", r.DryRun)

	span.SetAttributes(
		attribute.String("node_drainer.custom_cr.name", crName),
		attribute.Bool("node_drainer.custom_cr.created", true),
	)

	return fmt.Errorf("%w: waiting for custom drain CR to complete: %s", queue.ErrDrainInProgress, crName)
}

// customDrainDeleteTimeout bounds the deletion of a DrainRequest, so an API server that does not
// answer fails the deletion instead of holding the worker.
const customDrainDeleteTimeout = 10 * time.Second

func (r *Reconciler) deleteCustomDrainCRIfEnabled(ctx context.Context, healthEvent model.HealthEventWithStatus,
	event datastore.Event) {
	_ = r.DeleteCustomDrainCR(ctx, healthEvent, event)
}

// DeleteCustomDrainCR deletes the event's DrainRequest when custom drain is enabled. A missing
// DrainRequest is not an error, so a failed deletion can be retried. A cancellation deletes it before the
// event turns terminal, because a terminal event is not processed again and the plugin would go on with
// the drain. Cold start is one such caller: it ends a stale event with no pass.
//
// An event that recorded the built-in drain has no DrainRequest, so nothing is deleted and its cancellation does not
// need the API of the plugin. An event with no recorded method can be from a version that recorded none, so its
// DrainRequest is deleted.
func (r *Reconciler) DeleteCustomDrainCR(ctx context.Context, healthEvent model.HealthEventWithStatus,
	event datastore.Event) error {
	if !r.Config.TomlConfig.CustomDrain.Enabled ||
		healthEvent.HealthEventStatus.GetDrainDecision().GetMethod() == model.DrainMethodBuiltIn {
		return nil
	}

	nodeName := healthEvent.HealthEvent.NodeName

	ctx, span := tracing.StartSpan(ctx, "node_drainer.delete_custom_drain_cr")
	defer span.End()

	eventID, err := utils.ExtractDocumentID(event)
	if err != nil {
		slog.WarnContext(ctx, "Failed to extract document ID for custom drain CR deletion",
			"node", nodeName,
			"error", err)
		tracing.RecordError(span, err)

		return fmt.Errorf("extract document ID for custom drain CR deletion on node %s: %w", nodeName, err)
	}

	crName := customdrain.GenerateCRName(nodeName, eventID)
	span.SetAttributes(attribute.String("node_drainer.custom_cr.name", crName))

	deleteCtx, cancel := context.WithTimeout(ctx, customDrainDeleteTimeout)
	defer cancel()

	if err := r.customDrainClient.DeleteDrainCR(deleteCtx, crName); err != nil {
		slog.WarnContext(ctx, "Failed to delete custom drain CR",
			"node", nodeName,
			"crName", crName,
			"error", err)
		span.SetAttributes(
			attribute.String("node_drainer.error.type", "custom_drain_cr_deletion_error"),
			attribute.String("node_drainer.error.message", err.Error()),
		)

		return fmt.Errorf("delete custom drain CR %s: %w", crName, err)
	}

	slog.InfoContext(ctx, "Deleted custom drain CR",
		"node", nodeName,
		"crName", crName)

	return nil
}

func (r *Reconciler) handleCustomDrainCRCreationError(
	ctx context.Context,
	err error,
	nodeName string,
	healthEvent model.HealthEventWithStatus,
	event datastore.Event,
	database queue.DataStore,
) error {
	ctx, span := tracing.StartSpan(ctx, "node_drainer.handle_custom_drain_cr_creation_error")
	defer span.End()

	if _, ok := errors.AsType[*meta.NoKindMatchError](err); !ok {
		tracing.RecordError(span, err)
		span.SetAttributes(
			attribute.String("node_drainer.error.type", "custom_drain_cr_creation_error"),
			attribute.String("node_drainer.error.message", err.Error()),
		)

		return fmt.Errorf("failed to create custom drain CR for node %s: %w", nodeName, err)
	}

	slog.ErrorContext(ctx, "Custom drain CRD not found - marking drain as failed",
		"node", nodeName,
		"apiGroup", r.Config.TomlConfig.CustomDrain.ApiGroup,
		"kind", r.Config.TomlConfig.CustomDrain.Kind,
		"error", err)

	metrics.CustomDrainCRDNotFound.WithLabelValues(nodeName).Inc()

	if err := r.setDrainFailedStatus(ctx, healthEvent, event, database,
		fmt.Sprintf("Custom drain CRD not found: %v", err)); err != nil {
		slog.ErrorContext(ctx, "Failed to update drain failed status",
			"node", nodeName,
			"error", err)
		tracing.RecordError(span, err)
		span.SetAttributes(
			attribute.String("node_drainer.error.type", "set_drain_failed_status_error"),
			attribute.String("node_drainer.error.message", err.Error()),
		)

		return fmt.Errorf("failed to update drain failed status: %w", err)
	}

	if _, err := r.Config.StateManager.UpdateNVSentinelStateNodeLabel(ctx,
		nodeName, statemanager.DrainFailedLabelValue, false); err != nil {
		slog.ErrorContext(ctx, "Failed to update node label to drain-failed",
			"node", nodeName,
			"error", err)
		tracing.RecordError(span, err)
		span.SetAttributes(
			attribute.String("node_drainer.error.type", "update_nvsentinel_state_label"),
			attribute.String("node_drainer.error.message", err.Error()),
		)

		return fmt.Errorf("failed to update node label to drain-failed: %w", err)
	}

	r.queueManager.ClearNodeDraining(nodeName)

	return nil
}

// podsToDrain returns the names of the evictable pods on the node, by namespace, for the custom drain template. A
// namespace with no such pod gets no entry.
func (r *Reconciler) podsToDrain(ctx context.Context, namespaces []string, nodeName string,
	partialDrainEntity *protos.Entity) (map[string][]string, error) {
	podsToDrain := make(map[string][]string)

	for _, ns := range namespaces {
		pods, err := r.informers.FindEvictablePodsInNamespaceAndNode(ctx, ns, nodeName, partialDrainEntity)
		if err != nil {
			return nil, fmt.Errorf("failed to find evictable pods in namespace %s on node %s: %w", ns, nodeName, err)
		}

		if len(pods) > 0 {
			podNames := make([]string, 0, len(pods))

			for _, pod := range pods {
				podNames = append(podNames, pod.Name)
			}

			podsToDrain[ns] = podNames
		}
	}

	return podsToDrain, nil
}

func (r *Reconciler) setDrainFailedStatus(
	ctx context.Context,
	healthEvent model.HealthEventWithStatus,
	event datastore.Event,
	database queue.DataStore,
	reason string,
) error {
	ctx, span := tracing.StartSpan(ctx, "node_drainer.set_drain_failed_status")
	defer span.End()

	span.SetAttributes(
		attribute.String("node_drainer.fail_reason", reason),
	)

	documentID, err := utils.ExtractDocumentIDNative(event)
	if err != nil {
		tracing.RecordError(span, err)
		span.SetAttributes(
			attribute.String("node_drainer.error.type", "extract_document_id_error"),
			attribute.String("node_drainer.error.message", err.Error()),
		)

		return fmt.Errorf("failed to extract document ID: %w", err)
	}

	filter := map[string]any{fieldID: documentID}

	update := map[string]any{
		opSet: map[string]any{
			"healtheventstatus.userpodsevictionstatus": protos.OperationStatus{
				Status:  string(model.StatusFailed),
				Message: reason,
			},
			"healtheventstatus.spanids." + tracing.ServiceNodeDrainer: tracing.SpanIDFromSpan(tracing.SpanFromContext(ctx)),
		},
	}

	_, err = database.UpdateDocument(ctx, filter, update)
	if err != nil {
		tracing.RecordError(span, err)
		span.SetAttributes(
			attribute.String("node_drainer.error.type", "update_drain_failed_status_error"),
			attribute.String("node_drainer.error.message", err.Error()),
		)

		return fmt.Errorf("failed to update MongoDB drain failed status: %w", err)
	}

	slog.InfoContext(ctx, "Updated drain status to failed",
		"node", healthEvent.HealthEvent.NodeName,
		"reason", reason)

	return nil
}
