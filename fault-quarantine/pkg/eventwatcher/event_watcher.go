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

package eventwatcher

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"sync"
	"time"

	"github.com/nvidia/nvsentinel/commons/pkg/eventutil"
	"github.com/nvidia/nvsentinel/commons/pkg/tracing"
	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/coldstart"
	"github.com/nvidia/nvsentinel/fault-quarantine/pkg/metrics"
	"github.com/nvidia/nvsentinel/store-client/pkg/client"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
	"github.com/nvidia/nvsentinel/store-client/pkg/query"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	recoveredEventDedupRetention      = 24 * time.Hour
	liveRecoveryStoreRetryAttempts    = 4
	liveRecoveryStoreRetryInitialWait = 100 * time.Millisecond
	// A live health event that got no status is tried again for this long before the watcher stops. It is
	// the default window of the circuit breaker, and the reconciler sets the window that the breaker has.
	// The wait between two tries doubles from the initial wait up to the longest wait.
	liveEventRetryWindow      = 5 * time.Minute
	liveEventRetryInitialWait = time.Second
	liveEventRetryMaxWait     = 30 * time.Second
)

type liveSkipCompletionError struct {
	err error
}

func (e *liveSkipCompletionError) Error() string       { return e.err.Error() }
func (e *liveSkipCompletionError) Unwrap() error       { return e.err }
func (e *liveSkipCompletionError) withholdCheckpoint() {}

type recoveryOverlapLookupError struct {
	err error
}

func (e *recoveryOverlapLookupError) Error() string       { return e.err.Error() }
func (e *recoveryOverlapLookupError) Unwrap() error       { return e.err }
func (e *recoveryOverlapLookupError) withholdCheckpoint() {}

// unfinishedLiveEventError is the failure of a live event that left the event with no status.
type unfinishedLiveEventError struct {
	err error
}

func (e *unfinishedLiveEventError) Error() string       { return e.err.Error() }
func (e *unfinishedLiveEventError) Unwrap() error       { return e.err }
func (e *unfinishedLiveEventError) withholdCheckpoint() {}

// ErrRetryHandoff requires replay of a transient failure before FQ has
// durably transferred the hold. Waiting for LM is never a reason to replay.
var ErrRetryHandoff = errors.New("retry validation handoff")

// ErrHandoffQueued means the Node already carries the retry intent. Advance
// the stream without recording either a quarantine status or a terminal skip.
var ErrHandoffQueued = errors.New("validation handoff queued")

type checkpointWithholdingError interface {
	error
	withholdCheckpoint()
}

// liveEventRetryPolicy says for how long, and how often, the watcher tries a live health event again.
type liveEventRetryPolicy struct {
	window      time.Duration
	initialWait time.Duration
	maxWait     time.Duration
}

// liveEventRetry spaces out the tries of one live health event. The window starts at the first failure.
// A nil liveEventRetry never retries, which is what a replayed event gets.
type liveEventRetry struct {
	policy   liveEventRetryPolicy
	deadline time.Time
	wait     time.Duration
	tries    int
}

// next waits before the next try and logs the failure of the last one. It reports false when the
// window is over or fault-quarantine shuts down, so the caller keeps the last error.
//
// A try ends with the window (tryContext). So when the wait reaches the end of the window, next waits
// for the end and reports false, because a try that starts there cannot do anything.
func (r *liveEventRetry) next(ctx context.Context, lastErr error) bool {
	if r == nil || ctx.Err() != nil {
		return false
	}

	now := time.Now()

	if r.deadline.IsZero() {
		r.deadline = now.Add(r.policy.window)
		r.wait = r.policy.initialWait
	}

	remaining := r.deadline.Sub(now)
	if remaining <= 0 {
		return false
	}

	delay := min(r.wait, remaining)
	windowEnds := delay == remaining
	r.wait = min(r.wait*2, r.policy.maxWait)

	if windowEnds {
		slog.WarnContext(ctx, "Live health event got no status, waiting for the end of the retry window",
			"wait", delay, "error", lastErr)
	} else {
		r.tries++

		slog.WarnContext(ctx, "Live health event got no status, trying it again",
			"retry", r.tries, "wait", delay, "error", lastErr)
	}

	timer := time.NewTimer(delay)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return !windowEnds
	}
}

// tryContext returns the context of a try after the first one. It ends with the retry window, so a try that
// starts late in the window cannot run past it.
func (r *liveEventRetry) tryContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithDeadline(ctx, r.deadline)
}

type EventWatcher struct {
	changeStreamWatcher  client.ChangeStreamWatcher
	databaseClient       client.DatabaseClient
	processEventCallback func(
		ctx context.Context,
		event *model.HealthEventWithStatus,
	) (*model.Status, error)
	fetchDocIDsFn                         func(ctx context.Context, nodeName string) []string
	unprocessedEventsMetricUpdateInterval time.Duration
	lastProcessedObjectID                 LastProcessedObjectIDStore
	coldStartCallback                     func(ctx context.Context) error
	recoveredEventIDs                     sync.Map
	recoveryOverlapCutoff                 time.Time
	// healthEventStore is what the cancel uses to find a node's latest quarantining event.
	healthEventStore datastore.HealthEventStore
	// storeProvider tells which record ID format the store uses.
	storeProvider datastore.DataStoreProvider
	// liveEventRetry bounds the tries of a live health event that got no status.
	liveEventRetry liveEventRetryPolicy
}

type LastProcessedObjectIDStore interface {
	StoreLastProcessedObjectID(objID string)
	LoadLastProcessedObjectID() (string, bool)
}

type EventWatcherInterface interface {
	Start(ctx context.Context) error
	SetProcessEventCallback(callback func(ctx context.Context, event *model.HealthEventWithStatus) (*model.Status, error))
	SetFetchDocIDsFn(fn func(ctx context.Context, nodeName string) []string)
	SetColdStartCallback(callback func(ctx context.Context) error)
	ProcessStoredEvent(
		ctx context.Context,
		event model.HealthEventWithStatus,
		documentID string,
	) (coldstart.ProcessResult, error)
	CompleteStoredEvents(
		ctx context.Context,
		completions []coldstart.StoredEventCompletion,
	) error
	CancelLatestQuarantiningEvents(ctx context.Context, nodeName string, eventIDs []string, reason string) error
}

func NewEventWatcher(
	changeStreamWatcher client.ChangeStreamWatcher,
	databaseClient client.DatabaseClient,
	unprocessedEventsMetricUpdateInterval time.Duration,
	lastProcessedObjectID LastProcessedObjectIDStore,
) *EventWatcher {
	return &EventWatcher{
		changeStreamWatcher:                   changeStreamWatcher,
		databaseClient:                        databaseClient,
		unprocessedEventsMetricUpdateInterval: unprocessedEventsMetricUpdateInterval,
		lastProcessedObjectID:                 lastProcessedObjectID,
		liveEventRetry: liveEventRetryPolicy{
			window:      liveEventRetryWindow,
			initialWait: liveEventRetryInitialWait,
			maxWait:     liveEventRetryMaxWait,
		},
	}
}

// SetLiveEventRetryWindow sets for how long the watcher tries a live health event that got no status
// again before it stops. With a window of zero the watcher stops at the first failure.
func (w *EventWatcher) SetLiveEventRetryWindow(window time.Duration) {
	w.liveEventRetry.window = window
}

func (w *EventWatcher) SetProcessEventCallback(callback func(ctx context.Context,
	event *model.HealthEventWithStatus) (*model.Status, error)) {
	w.processEventCallback = callback
}

func (w *EventWatcher) SetFetchDocIDsFn(fn func(ctx context.Context, nodeName string) []string) {
	w.fetchDocIDsFn = fn
}

// SetHealthEventStore sets the store, and its provider, that the cancel reads from.
func (w *EventWatcher) SetHealthEventStore(store datastore.HealthEventStore, provider datastore.DataStoreProvider) {
	w.healthEventStore = store
	w.storeProvider = provider
}

func (w *EventWatcher) SetColdStartCallback(callback func(ctx context.Context) error) {
	w.coldStartCallback = callback
}

func (w *EventWatcher) Start(ctx context.Context) error {
	return w.StartWithWorker(ctx, nil)
}

// StartWithWorker starts retries only after cold start has restored newer faults.
func (w *EventWatcher) StartWithWorker(ctx context.Context, worker func(context.Context)) error {
	slog.InfoContext(ctx, "Starting event watcher")

	if w.changeStreamWatcher != nil {
		// Events at or before this boundary may also be handled by cold start.
		// Keep it before opening the stream so there is no unchecked overlap gap.
		w.recoveryOverlapCutoff = time.Now().UTC()
		w.changeStreamWatcher.Start(ctx)
	} else {
		<-ctx.Done()
		return nil
	}

	var workers sync.WaitGroup
	defer workers.Wait()

	workerCtx, stopWorkers := context.WithCancel(ctx)
	defer stopWorkers()

	go w.updateUnprocessedEventsMetric(workerCtx)

	if err := w.runColdStart(ctx); err != nil {
		w.closeAfterColdStart(ctx)

		return err
	}

	if ctx.Err() != nil {
		w.closeAfterColdStart(ctx)

		return nil //nolint:nilerr // Cancellation is the expected shutdown path.
	}

	w.armRecoveredEventExpiry(time.Now())
	go w.expireRecoveredEventIDs(ctx)

	if worker != nil {
		workers.Go(func() { worker(workerCtx) })
	}

	watchDoneCh := make(chan error, 1)

	go func() {
		err := w.watchEvents(ctx)
		if err != nil {
			slog.ErrorContext(ctx, "Event watcher goroutine failed", "error", err)

			watchDoneCh <- err
		} else {
			slog.ErrorContext(ctx, "Event watcher goroutine exited unexpectedly, event processing has stopped")

			watchDoneCh <- fmt.Errorf("event watcher channel closed unexpectedly")
		}
	}()

	var watchErr error

	select {
	case <-ctx.Done():
		slog.InfoContext(ctx, "Context cancelled, stopping event watcher")
	case err := <-watchDoneCh:
		slog.ErrorContext(ctx, "Event watcher terminated unexpectedly, initiating shutdown", "error", err)
		watchErr = fmt.Errorf("event watcher terminated: %w", err)
	}

	if w.changeStreamWatcher != nil {
		w.changeStreamWatcher.Close(ctx)
	}

	return watchErr
}

func (w *EventWatcher) runColdStart(ctx context.Context) error {
	if w.coldStartCallback == nil {
		return nil
	}

	err := w.coldStartCallback(ctx)
	if err == nil {
		return nil
	}

	if errors.Is(err, context.Canceled) && ctx.Err() != nil {
		slog.InfoContext(ctx, "Cold-start recovery stopped during shutdown")

		return nil //nolint:nilerr // Cancellation is the expected shutdown path.
	}

	return fmt.Errorf("cold-start recovery failed: %w", err)
}

func (w *EventWatcher) closeAfterColdStart(ctx context.Context) {
	if err := w.changeStreamWatcher.Close(ctx); err != nil {
		slog.ErrorContext(ctx, "Failed to close event watcher after cold-start failure", "error", err)
	}
}

func (w *EventWatcher) watchEvents(ctx context.Context) error {
	for event := range w.changeStreamWatcher.Events() {
		metrics.TotalEventsReceived.Inc()

		if processErr := w.processEvent(ctx, event); processErr != nil {
			var withholdErr checkpointWithholdingError
			if errors.As(processErr, &withholdErr) || errors.Is(processErr, ErrRetryHandoff) {
				return fmt.Errorf("live event requires replay before checkpointing: %w", processErr)
			}

			slog.ErrorContext(ctx, "Event processing failed, but still marking as processed to proceed ahead",
				"error", processErr)
		}

		// Extract the resume token from the event to avoid race condition
		// where the change stream cursor advances before we call MarkProcessed
		resumeToken := event.GetResumeToken()
		if err := w.changeStreamWatcher.MarkProcessed(ctx, resumeToken); err != nil {
			metrics.ProcessingErrors.WithLabelValues("mark_processed_error").Inc()
			slog.ErrorContext(ctx, "Failed to mark event as processed", "error", err)

			return fmt.Errorf("failed to mark event as processed: %w", err)
		}
	}

	return nil
}

func (w *EventWatcher) processEvent(ctx context.Context, event client.Event) error {
	healthEventWithStatus := model.HealthEventWithStatus{}

	err := event.UnmarshalDocument(&healthEventWithStatus)
	if err != nil {
		metrics.ProcessingErrors.WithLabelValues("unmarshal_error").Inc()

		return fmt.Errorf("failed to unmarshal event: %w", err)
	}

	slog.DebugContext(ctx, "Processing event", "event", healthEventWithStatus)

	eventID, err := event.GetDocumentID()
	if err != nil {
		return fmt.Errorf("error getting document ID: %w", err)
	}

	// GetRecordUUID returns the actual database primary key:
	//   MongoDB  → ObjectID hex (same as GetDocumentID)
	//   PostgreSQL → UUID (different from the changelog sequence ID returned by GetDocumentID)
	recordUUID, err := event.GetRecordUUID()
	if err != nil {
		return fmt.Errorf("error getting record UUID: %w", err)
	}

	// Store the record UUID on the proto so that when it is serialized into the
	// quarantineHealthEvent annotation, node-drainer can use it for DB lookups
	// (e.g. checking whether previous drains completed for the node).
	if healthEventWithStatus.HealthEvent != nil {
		healthEventWithStatus.HealthEvent.Id = recordUUID
	}

	w.lastProcessedObjectID.StoreLastProcessedObjectID(eventID)

	skip, err := w.shouldSkipRecoveredLiveEvent(
		ctx, healthEventWithStatus.CreatedAt, recordUUID)
	if err != nil {
		return err
	}

	if skip {
		return nil
	}

	ctx = coldstart.WithRecoveryPosition(ctx, w.healthEventStore, healthEventWithStatus.HealthEvent,
		healthEventWithStatus.CreatedAt, recordUUID)

	processed, err := w.processHealthEvent(ctx, &healthEventWithStatus, recordUUID, eventID)
	if errors.Is(err, ErrHandoffQueued) {
		return nil
	}

	if err != nil {
		return unfinishedLiveEvent(ctx, processed, err)
	}

	return w.completeLiveEventIfSkipped(ctx, recordUUID, processed)
}

// unfinishedLiveEvent marks a failure that left a live event with no status after the retries, so that
// the watcher stops in place of moving on to the next event. Cold start then replays the event on the
// next startup. It is the only thing that replays an event with no status, and it runs only at startup.
//
// A permanent error fails the same way on a replay, and a shutdown is not a failure of the event, so
// neither is marked.
func unfinishedLiveEvent(ctx context.Context, processed bool, err error) error {
	if processed || ctx.Err() != nil || coldstart.IsPermanentError(err) {
		return err
	}

	metrics.ProcessingErrors.WithLabelValues("live_event_unfinished").Inc()

	return &unfinishedLiveEventError{err: err}
}

func (w *EventWatcher) shouldSkipRecoveredLiveEvent(
	ctx context.Context,
	createdAt time.Time,
	recordUUID string,
) (bool, error) {
	if expiry, recovered := w.recoveredEventIDs.LoadAndDelete(recordUUID); recovered {
		expiresAt, ok := expiry.(time.Time)
		if ok && (expiresAt.IsZero() || time.Now().Before(expiresAt)) {
			slog.DebugContext(ctx, "Skipping live duplicate of a recovered event", "eventID", recordUUID)

			return true, nil
		}
	}

	alreadyTerminal, err := w.recoveryOverlapEventAlreadyTerminal(ctx, createdAt, recordUUID)
	if err != nil {
		return false, err
	}

	if alreadyTerminal {
		slog.DebugContext(ctx, "Skipping durably completed recovery-overlap event", "eventID", recordUUID)
	}

	return alreadyTerminal, nil
}

func (w *EventWatcher) recoveryOverlapEventAlreadyTerminal(
	ctx context.Context,
	createdAt time.Time,
	recordUUID string,
) (bool, error) {
	if w.recoveryOverlapCutoff.IsZero() ||
		(!createdAt.IsZero() && createdAt.After(w.recoveryOverlapCutoff)) {
		return false, nil
	}

	nodeStatusPath := "healtheventstatus.nodequarantined"
	terminalStatus := query.Or(
		query.Eq(coldstart.RecoveryCompletionStatusPath, coldstart.RecoveryCompletionValue),
		query.And(
			query.Ne(nodeStatusPath, nil),
			query.Ne(nodeStatusPath, ""),
			query.Ne(nodeStatusPath, string(model.StatusNotStarted)),
		),
	)
	filter := query.New().Build(query.And(query.Eq("_id", recordUUID), terminalStatus))
	limit := int64(1)

	var count int64

	err := retryLiveRecoveryStoreOperation(ctx, func() error {
		var err error

		count, err = w.databaseClient.CountDocuments(ctx, filter, &client.CountOptions{Limit: &limit})

		return err
	})
	if err != nil {
		return false, &recoveryOverlapLookupError{err: fmt.Errorf(
			"failed to check recovery-overlap state for event %s: %w", recordUUID, err)}
	}

	return count > 0, nil
}

func (w *EventWatcher) completeLiveEventIfSkipped(
	ctx context.Context,
	recordUUID string,
	processed bool,
) error {
	if processed {
		return nil
	}

	if err := ctx.Err(); err != nil {
		return err
	}

	// A successful callback with no status is an intentional terminal skip. Record
	// that decision while the event is live so a later cold start cannot reapply it
	// under a different rule configuration.
	err := retryLiveRecoveryStoreOperation(ctx, func() error {
		return w.databaseClient.UpdateDocumentStatus(
			ctx, recordUUID, coldstart.RecoveryCompletionStatusPath, coldstart.RecoveryCompletionValue)
	})
	if err != nil {
		metrics.ProcessingErrors.WithLabelValues("update_recovery_completion_status_error").Inc()

		return &liveSkipCompletionError{err: fmt.Errorf(
			"failed to record skipped live event completion: %w", err)}
	}

	return nil
}

func retryLiveRecoveryStoreOperation(ctx context.Context, operation func() error) error {
	var lastErr error

	for attempt := range liveRecoveryStoreRetryAttempts {
		if err := ctx.Err(); err != nil {
			return err
		}

		lastErr = operation()
		if lastErr == nil {
			return nil
		}

		if attempt == liveRecoveryStoreRetryAttempts-1 {
			break
		}

		delay := liveRecoveryStoreRetryInitialWait * time.Duration(1<<attempt)

		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}

			return ctx.Err()
		case <-timer.C:
		}
	}

	return lastErr
}

// ProcessStoredEvent sends a durable health-event document through the same
// callback and status update path used for live change-stream events.
func (w *EventWatcher) ProcessStoredEvent(
	ctx context.Context,
	healthEventWithStatus model.HealthEventWithStatus,
	recordUUID string,
) (coldstart.ProcessResult, error) {
	recoveryCtx := coldstart.WithRecoveryContext(ctx)

	processed, err := w.processHealthEvent(
		recoveryCtx, &healthEventWithStatus, recordUUID, recordUUID)
	if errors.Is(err, ErrHandoffQueued) {
		w.rememberRecoveredEvent(recordUUID)

		return coldstart.ProcessResultDeferred, nil
	}

	if err != nil {
		if !coldstart.IsPermanentError(err) {
			return coldstart.ProcessResultFailed, fmt.Errorf("recovered event processing failed: %w", err)
		}

		slog.ErrorContext(ctx, "Skipping stored event with a permanent processing error", "error", err)

		if !processed {
			return coldstart.ProcessResultInvalid, nil
		}
	}

	if !processed {
		return coldstart.ProcessResultSkipped, nil
	}

	w.rememberRecoveredEvent(recordUUID)

	return coldstart.ProcessResultProcessed, nil
}

// CompleteStoredEvents prevents terminal recovery decisions from becoming part
// of every subsequent startup scan. One update per scan batch avoids a database
// round trip for every historical event.
func (w *EventWatcher) CompleteStoredEvents(
	ctx context.Context,
	completions []coldstart.StoredEventCompletion,
) error {
	if len(completions) == 0 {
		return nil
	}

	ids, deduplicated := completionIDs(completions)

	if len(ids) == 0 {
		return nil
	}

	filter := query.New().Build(query.In("_id", ids))
	update := query.NewUpdate().Set(
		coldstart.RecoveryCompletionStatusPath, coldstart.RecoveryCompletionValue)

	if _, err := w.databaseClient.UpdateManyDocuments(ctx, filter, update); err != nil {
		return fmt.Errorf("failed to update recovery completion statuses: %w", err)
	}

	for id := range deduplicated {
		w.rememberRecoveredEvent(id)
	}

	return nil
}

func completionIDs(completions []coldstart.StoredEventCompletion) ([]any, map[string]struct{}) {
	ids := make([]any, 0, len(completions))
	seen := make(map[string]struct{}, len(completions))
	deduplicated := make(map[string]struct{}, len(completions))

	for _, completion := range completions {
		id := completion.DocumentID
		if id.String == "" || id.Native == nil {
			continue
		}

		// Every completion is a terminal recovery decision. Suppress its buffered
		// live copy regardless of whether recovery processed, skipped, rejected, or
		// superseded it; replaying any of those decisions under a different state
		// or rule configuration is precisely what the completion marker prevents.
		deduplicated[id.String] = struct{}{}

		if _, exists := seen[id.String]; exists {
			continue
		}

		seen[id.String] = struct{}{}
		ids = append(ids, id.Native)
	}

	return ids, deduplicated
}

func (w *EventWatcher) rememberRecoveredEvent(eventID string) {
	// Keep an unarmed deadline until Start gives every recovered ID the same
	// retention window. Starting it here could expire early IDs during a long
	// cold start.
	w.recoveredEventIDs.Store(eventID, time.Time{})
}

func (w *EventWatcher) armRecoveredEventExpiry(now time.Time) {
	expiresAt := now.Add(recoveredEventDedupRetention)

	w.recoveredEventIDs.Range(func(key, _ any) bool {
		w.recoveredEventIDs.Store(key, expiresAt)

		return true
	})
}

func (w *EventWatcher) expireRecoveredEventIDs(ctx context.Context) {
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			w.recoveredEventIDs.Range(func(key, value any) bool {
				expiresAt, ok := value.(time.Time)
				if !ok || expiresAt.IsZero() || !now.Before(expiresAt) {
					w.recoveredEventIDs.Delete(key)
				}

				return true
			})
		}
	}
}

func (w *EventWatcher) processHealthEvent(
	ctx context.Context,
	healthEventWithStatus *model.HealthEventWithStatus,
	recordUUID string,
	eventID string,
) (bool, error) {
	if healthEventWithStatus.HealthEvent == nil || healthEventWithStatus.HealthEventStatus == nil {
		return false, fmt.Errorf("health event or status is nil")
	}

	if w.processEventCallback == nil {
		return false, fmt.Errorf("process event callback is not configured")
	}

	healthEventWithStatus.HealthEvent.Id = recordUUID

	traceID := tracing.TraceIDFromMetadata(healthEventWithStatus.HealthEvent.GetMetadata())
	parentSpanID := tracing.ParentSpanID(healthEventWithStatus.HealthEventStatus.SpanIds, tracing.ServicePlatformConnector)

	// Short-lived span that marks the exact moment fault-quarantine received the
	// event. It ends immediately so it appears in the trace backend before
	// processing finishes, making it easy to see ingestion-to-processing latency.
	ctx, receivedSpan := tracing.StartSpanWithLinkFromTraceContext(ctx, traceID,
		parentSpanID, "fault_quarantine.event_received")
	tracing.AddHealthEventStatusAttributes(receivedSpan, healthEventWithStatus.HealthEventStatus, eventID)

	receivedSpan.End()

	// Processing span wraps the callback and subsequent DB status update so they
	// share the same trace context.
	ctx, processSpan := tracing.StartSpan(ctx, "fault_quarantine.process_event")
	defer processSpan.End()

	startTime := time.Now()

	var sourceDocIDs []string

	if healthEventWithStatus.HealthEvent.GetIsHealthy() && w.fetchDocIDsFn != nil {
		sourceDocIDs = w.fetchDocIDsFn(ctx, healthEventWithStatus.HealthEvent.GetNodeName())
	}

	retry := w.newLiveEventRetry(ctx)

	status, processErr := w.callbackWithLiveRetry(ctx, retry, healthEventWithStatus)
	if withholdTransientRecoveryStatus(ctx, processErr) {
		// A partial status would remove this event from the next cold-start query,
		// permanently losing any rule action skipped by the transient failure.
		metrics.EventHandlingDuration.Observe(time.Since(startTime).Seconds())

		return false, processErr
	}

	if status != nil {
		if err := w.updateStatusWithLiveRetry(ctx, retry, recordUUID, status); err != nil {
			slog.ErrorContext(ctx, "Failed to update node quarantine status", "error", err)

			return false, errors.Join(processErr, fmt.Errorf("failed to update node quarantine status: %w", err))
		}

		EmitNodeQuarantineDuration(status, healthEventWithStatus)

		if *status == model.UnQuarantined {
			w.emitRemediationDurationFromDocIDs(ctx, sourceDocIDs)
		}
	}

	duration := time.Since(startTime).Seconds()
	metrics.EventHandlingDuration.Observe(duration)

	return status != nil, processErr
}

func withholdTransientRecoveryStatus(ctx context.Context, err error) bool {
	return errors.Is(err, ErrRetryHandoff) || errors.Is(err, ErrHandoffQueued) ||
		(coldstart.IsRecoveryContext(ctx) && err != nil && !coldstart.IsPermanentError(err))
}

// newLiveEventRetry returns the retries of one live health event. A replayed event gets none, because
// cold start counts its failure and the startup decides what to do with it.
func (w *EventWatcher) newLiveEventRetry(ctx context.Context) *liveEventRetry {
	if coldstart.IsRecoveryContext(ctx) {
		return nil
	}

	return &liveEventRetry{policy: w.liveEventRetry}
}

// callbackWithLiveRetry runs the callback again while it fails and returns no status. That is the
// failure that leaves a live event with nothing to replay it until the next startup. A permanent
// error fails the same way on every try, so it is not tried again. Neither is ErrHandoffQueued: the
// node carries the retry of that handoff, and the stream goes on.
func (w *EventWatcher) callbackWithLiveRetry(
	ctx context.Context,
	retry *liveEventRetry,
	healthEventWithStatus *model.HealthEventWithStatus,
) (*model.Status, error) {
	status, err := w.processEventCallback(ctx, healthEventWithStatus)

	for status == nil && triedAgain(err) && retry.next(ctx, err) {
		status, err = w.callbackInRetryWindow(ctx, retry, healthEventWithStatus)
	}

	return status, err
}

// callbackInRetryWindow runs the callback for a try after the first one. The try ends with the retry window.
//
// The callback can return no status and no error because the window ended. It does so when the circuit breaker
// trips, because it then holds the health event until its context ends. The health event is not processed, so
// that is an error here. With no error, the event watcher would record the health event as skipped for good.
func (w *EventWatcher) callbackInRetryWindow(
	ctx context.Context,
	retry *liveEventRetry,
	healthEventWithStatus *model.HealthEventWithStatus,
) (*model.Status, error) {
	tryCtx, cancel := retry.tryContext(ctx)
	defer cancel()

	status, err := w.processEventCallback(tryCtx, healthEventWithStatus)
	if status == nil && err == nil && tryCtx.Err() != nil && ctx.Err() == nil {
		return nil, fmt.Errorf("the retry window ended before the health event was processed: %w", tryCtx.Err())
	}

	return status, err
}

// triedAgain reports whether the watcher tries a live health event again after the callback failed with err.
func triedAgain(err error) bool {
	return err != nil && !coldstart.IsPermanentError(err) && !errors.Is(err, ErrHandoffQueued)
}

// updateStatusWithLiveRetry writes the status again while the write fails. The node already has the
// result of the callback, so only the write is repeated and the status stays the one that the
// callback returned.
func (w *EventWatcher) updateStatusWithLiveRetry(
	ctx context.Context,
	retry *liveEventRetry,
	recordUUID string,
	status *model.Status,
) error {
	err := w.updateNodeQuarantineStatus(ctx, recordUUID, status)

	for err != nil {
		metrics.ProcessingErrors.WithLabelValues("update_quarantine_status_error").Inc()

		if !retry.next(ctx, err) {
			return err
		}

		tryCtx, cancel := retry.tryContext(ctx)
		err = w.repeatStatusWrite(tryCtx, recordUUID, status)

		cancel()
	}

	return nil
}

// repeatStatusWrite writes the status again unless the event was cancelled in the meantime. The
// datastore can store a write and lose its answer, and a manual uncordon can then cancel the event
// while the watcher waits. A second write would bring the cancelled event back as quarantined.
func (w *EventWatcher) repeatStatusWrite(ctx context.Context, recordUUID string, status *model.Status) error {
	filter := query.New().Build(query.And(
		query.Eq("_id", recordUUID),
		query.Eq("healtheventstatus.nodequarantined", string(model.Cancelled)),
	))
	limit := int64(1)

	cancelled, err := w.databaseClient.CountDocuments(ctx, filter, &client.CountOptions{Limit: &limit})
	if err != nil {
		return fmt.Errorf("error reading the event before the status write is repeated: %w", err)
	}

	if cancelled > 0 {
		slog.InfoContext(ctx, "Health event was cancelled while its status write was retried, leaving it cancelled",
			"id", recordUUID)

		return nil
	}

	return w.updateNodeQuarantineStatus(ctx, recordUUID, status)
}

func EmitNodeQuarantineDuration(status *model.Status, healthEventWithStatus *model.HealthEventWithStatus) {
	if status == nil || *status != model.Quarantined {
		return
	}

	if healthEventWithStatus.HealthEvent == nil || healthEventWithStatus.HealthEvent.GetGeneratedTimestamp() == nil {
		return
	}

	genTs := healthEventWithStatus.HealthEvent.GetGeneratedTimestamp().AsTime()
	duration := time.Since(genTs).Seconds()

	slog.Info("Node quarantine duration", "duration", duration)

	if duration > 0 {
		metrics.NodeQuarantineDuration.Observe(duration)
	}
}

func (w *EventWatcher) emitRemediationDurationFromDocIDs(ctx context.Context, docIDs []string) {
	seen := make(map[string]struct{}, len(docIDs))

	uniqueIDs := make([]any, 0, len(docIDs))
	for _, id := range docIDs {
		if id == "" {
			continue
		}

		if _, dup := seen[id]; dup {
			continue
		}

		seen[id] = struct{}{}
		uniqueIDs = append(uniqueIDs, id)
	}

	if len(uniqueIDs) == 0 {
		return
	}

	lookupCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	filter := query.New().Build(query.In("_id", uniqueIDs))

	cursor, err := w.databaseClient.Find(lookupCtx, filter, nil)
	if err != nil {
		slog.WarnContext(ctx, "emitRemediationDurationFromDocIDs: Find failed", "error", err)
		return
	}

	defer cursor.Close(lookupCtx)

	for cursor.Next(lookupCtx) {
		var doc remediationDoc
		if err := cursor.Decode(&doc); err != nil {
			slog.WarnContext(ctx, "emitRemediationDurationFromDocIDs: Decode failed", "error", err)
			continue
		}

		if doc.HealthEvent.GeneratedTimestamp == nil {
			slog.WarnContext(ctx, "emitRemediationDurationFromDocIDs: generatedTimestamp missing",
				"node", doc.HealthEvent.NodeName)

			continue
		}

		genTs := time.Unix(doc.HealthEvent.GeneratedTimestamp.Seconds,
			int64(doc.HealthEvent.GeneratedTimestamp.Nanos))

		qft := protoTsToTimePtr(doc.HealthEventStatus.QuarantineFinishTimestamp, doc.HealthEvent.NodeName)
		dft := protoTsToTimePtr(doc.HealthEventStatus.DrainFinishTimestamp, doc.HealthEvent.NodeName)

		EmitRemediationDuration(
			doc.HealthEvent.NodeName,
			model.GetEffectiveAction(&protos.HealthEvent{
				RecommendedAction: protos.RecommendedAction(doc.HealthEvent.RecommendedAction),
				EscalationActions: doc.HealthEvent.EscalationActions,
			}).String(),
			genTs,
			qft,
			dft,
		)
	}

	if err := cursor.Err(); err != nil {
		slog.WarnContext(ctx, "emitRemediationDurationFromDocIDs: cursor error", "error", err)
	}
}

type remediationDoc struct {
	HealthEvent struct {
		NodeName           string       `bson:"nodename" json:"nodeName"`
		GeneratedTimestamp *dbTimestamp `bson:"generatedtimestamp" json:"generatedTimestamp"`
		RecommendedAction  int32        `bson:"recommendedaction" json:"recommendedAction"`
		EscalationActions  []string     `bson:"escalationactions" json:"escalationActions"`
	} `bson:"healthevent" json:"healthEvent"`
	HealthEventStatus struct {
		QuarantineFinishTimestamp *dbTimestamp `bson:"quarantinefinishtimestamp,omitempty" json:"quarantineFinishTimestamp"`
		DrainFinishTimestamp      *dbTimestamp `bson:"drainfinishtimestamp,omitempty" json:"drainFinishTimestamp"`
	} `bson:"healtheventstatus" json:"healthEventStatus"`
}

type dbTimestamp struct {
	Seconds int64 `bson:"seconds" json:"seconds"`
	Nanos   int32 `bson:"nanos" json:"nanos"`
}

func protoTsToTimePtr(ts *dbTimestamp, nodeName string) *time.Time {
	if ts == nil {
		slog.Warn("protoTsToTimePtr: received nil timestamp", "node", nodeName)

		return nil
	}

	t := time.Unix(ts.Seconds, int64(ts.Nanos))

	return &t
}

func EmitRemediationDuration(nodeName, recommendedAction string, genTs time.Time, qft, dft *time.Time) {
	now := time.Now()

	if duration := now.Sub(genTs).Seconds(); duration > 0 {
		metrics.NodeRemediationDurationSeconds.WithLabelValues(recommendedAction).Observe(duration)
		slog.Info("Node remediation duration (end-to-end)",
			"node", nodeName, "recommended_action", recommendedAction, "duration_seconds", duration)
	}

	if qft != nil && dft != nil {
		drainDuration := dft.Sub(*qft).Seconds()
		endToEnd := now.Sub(genTs).Seconds()

		if durationExcludingDrain := endToEnd - drainDuration; durationExcludingDrain > 0 {
			metrics.NodeRemediationDurationExcludingDrainSeconds.
				WithLabelValues(recommendedAction).Observe(durationExcludingDrain)
			slog.Info("Node remediation duration (excluding drain)",
				"node", nodeName, "recommended_action", recommendedAction,
				"duration_seconds", durationExcludingDrain)
		}
	}
}

func (w *EventWatcher) updateUnprocessedEventsMetric(ctx context.Context) {
	ticker := time.NewTicker(w.unprocessedEventsMetricUpdateInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			objID, ok := w.lastProcessedObjectID.LoadLastProcessedObjectID()
			if !ok {
				// No processed event yet, so there is no checkpoint to count
				// from: the backlog is unknown, not zero. Report -1, matching
				// the unsupported-watcher branch below — a 0 would read as an
				// empty backlog on every tick before the first event.
				slog.DebugContext(ctx, "No processed event yet, reporting backlog as unknown")
				metrics.EventBacklogSize.Set(-1)

				continue
			}

			// Try to get metrics if the watcher supports it
			if metricsWatcher, ok := w.changeStreamWatcher.(client.ChangeStreamMetrics); ok {
				unprocessedCount, err := metricsWatcher.GetUnprocessedEventCount(ctx, objID)
				if err != nil {
					slog.DebugContext(ctx, "Failed to get unprocessed event count", "error", err)
					continue
				}

				metrics.EventBacklogSize.Set(float64(unprocessedCount))
				slog.DebugContext(ctx, "Updated unprocessed events metric", "count", unprocessedCount, "afterObjectID", objID)
			} else {
				slog.DebugContext(ctx, "Change stream watcher does not support metrics")
				metrics.EventBacklogSize.Set(-1)
			}
		}
	}
}

// CompleteHandoff records the original recovery, not a new event or a stream checkpoint.
func (w *EventWatcher) CompleteHandoff(ctx context.Context, recordUUID string) error {
	status := model.UnQuarantined

	return w.updateNodeQuarantineStatus(ctx, recordUUID, &status)
}

func (w *EventWatcher) updateNodeQuarantineStatus(
	ctx context.Context,
	eventID string,
	nodeQuarantinedStatus *model.Status,
) error {
	// Create a span for the DB status update. This span's ID becomes the parent
	// for downstream consumers (node-drainer) because the status write is the
	// trigger point for their change stream.
	spanCtx, dbSpan := tracing.StartSpan(ctx, "fault_quarantine.db.update_status")
	defer dbSpan.End()

	dbSpan.SetAttributes(
		attribute.String("fault_quarantine.event.status", string(*nodeQuarantinedStatus)),
	)

	err := client.UpdateHealthEventNodeQuarantineStatus(spanCtx, w.databaseClient, eventID,
		string(*nodeQuarantinedStatus), tracing.SpanIDFromSpan(dbSpan))
	if err != nil {
		return fmt.Errorf("error updating node quarantine status: %w", err)
	}

	slog.InfoContext(ctx, "Document updated with status", "id", eventID, "status", *nodeQuarantinedStatus)

	return nil
}

// A record ID is an ObjectID in MongoDB and a UUID in PostgreSQL.
var (
	objectIDPattern = regexp.MustCompile(`^[0-9a-fA-F]{24}$`)
	uuidPattern     = regexp.MustCompile(
		`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)
)

// CancelLatestQuarantiningEvents marks the node's current quarantine Cancelled. That is the
// latest Quarantined event, the AlreadyQuarantined events after it, and the events in eventIDs
// from the node's quarantine annotation. The IDs catch an event that was stored just before the
// first one. If a healthy event already ended the quarantine, or the first event has no status,
// only the events in eventIDs are cancelled.
//
// The first event is cancelled last. If a call fails partway it stays Quarantined, so the next
// call finds the same events and cancels the rest.
func (w *EventWatcher) CancelLatestQuarantiningEvents(
	ctx context.Context,
	nodeName string,
	eventIDs []string,
	reason string,
) error {
	_, span := tracing.StartSpan(ctx, "fault_quarantine.cancel_latest_quarantining_events")
	defer span.End()

	span.SetAttributes(
		attribute.String("fault_quarantine.node_name", nodeName),
		attribute.String("fault_quarantine.cancel.reason", reason),
	)

	first, open, err := w.findOpenSession(ctx, nodeName)
	if err != nil {
		slog.ErrorContext(ctx, "Error finding latest quarantining event", "node", nodeName, "error", err)
		tracing.RecordError(span, err)
		span.SetAttributes(
			attribute.String("fault_quarantine.error.type", "error_finding_latest_quarantining_event"),
			attribute.String("fault_quarantine.error.message", err.Error()),
		)

		return fmt.Errorf("error finding latest quarantining event for node %s: %w", nodeName, err)
	}

	session := w.sessionEvents(first, open, eventIDs)
	if len(session) == 0 {
		slog.InfoContext(ctx, "Latest event is not Quarantined, no events to cancel", "node", nodeName)

		span.SetAttributes(
			attribute.String("fault_quarantine.error.type", "latest_event_not_quarantined"),
			attribute.String("fault_quarantine.error.message", "latest event is not Quarantined"),
		)

		return nil
	}

	firstEvent, eventSpan := startCancelSpan(ctx, first, open)
	defer eventSpan.End()

	// Keep the caller's deadline for the store calls.
	ctx = trace.ContextWithSpan(ctx, eventSpan)

	cancelled, err := w.cancelSession(ctx, nodeName, session)
	if err != nil {
		tracing.RecordError(eventSpan, err)
		eventSpan.SetAttributes(
			attribute.String("fault_quarantine.error.type", "error_cancelling_quarantining_events"),
			attribute.String("fault_quarantine.error.message", err.Error()),
		)

		return fmt.Errorf("error cancelling quarantining events for node %s: %w", nodeName, err)
	}

	slog.InfoContext(ctx, "Updated quarantining events to cancelled status",
		"node", nodeName,
		"documentsUpdated", cancelled)

	// A repeat call finds nothing open, so the duration is only counted once.
	if open {
		emitCancelledRemediationDuration(nodeName, firstEvent)
	}

	eventSpan.SetAttributes(
		attribute.String("fault_quarantine.event.node_quarantined", string(model.Cancelled)),
		attribute.String("fault_quarantine.event.reason", reason),
	)

	return nil
}

// sessionEvents returns the conditions that select the events to cancel. That is everything
// from the first event on, plus the events in eventIDs.
func (w *EventWatcher) sessionEvents(
	first *datastore.HealthEventWithStatus,
	open bool,
	eventIDs []string,
) []query.Condition {
	var session []query.Condition

	if open {
		session = append(session, query.Gte("createdAt", first.CreatedAt))
	}

	if ids := w.recordIDs(eventIDs); len(ids) > 0 {
		session = append(session, query.In("_id", ids))
	}

	return session
}

// cancelSession cancels the AlreadyQuarantined events first and the Quarantined ones after, so
// the first event goes last. It returns how many events were cancelled.
func (w *EventWatcher) cancelSession(ctx context.Context, nodeName string, session []query.Condition) (int64, error) {
	var cancelled int64

	for _, status := range []model.Status{model.AlreadyQuarantined, model.Quarantined} {
		for _, events := range session {
			updateResult, err := w.cancelEvents(ctx, query.And(
				query.Eq("healthevent.nodename", nodeName),
				query.Eq("healtheventstatus.nodequarantined", string(status)),
				events,
			))
			if err != nil {
				return cancelled, err
			}

			cancelled += updateResult.ModifiedCount
		}
	}

	return cancelled, nil
}

// findOpenSession returns the first event of the node's current quarantine. That event stays
// Quarantined even after a healthy event ends the quarantine, and the healthy event is stored
// later as UnQuarantined. So the quarantine is open when the latest of the two is Quarantined.
func (w *EventWatcher) findOpenSession(
	ctx context.Context,
	nodeName string,
) (*datastore.HealthEventWithStatus, bool, error) {
	if w.healthEventStore == nil {
		return nil, false, errors.New("health event store is not configured")
	}

	filter := query.New().Build(query.And(
		query.Eq("healthevent.nodename", nodeName),
		query.In("healtheventstatus.nodequarantined",
			[]any{string(model.Quarantined), string(model.UnQuarantined)}),
	))

	var latest *datastore.HealthEventWithStatus

	err := retryLiveRecoveryStoreOperation(ctx, func() error {
		var findErr error

		latest, findErr = w.healthEventStore.FindLatestHealthEventByQuery(ctx, filter)

		return findErr
	})
	if err != nil {
		return nil, false, err
	}

	if latest == nil {
		slog.WarnContext(ctx, "No quarantining/unquarantining events found for node", "node", nodeName)
		return nil, false, nil
	}

	status := latest.HealthEventStatus.NodeQuarantined

	return latest, status != nil && string(*status) == string(model.Quarantined), nil
}

// recordIDs keeps only the IDs in the store's own format. Older FQ versions wrote other values
// to the annotation, and an annotation can outlive a datastore change. PostgreSQL rejects a
// query for an ID that isn't a UUID, so one bad ID would fail every cancel for the node.
func (w *EventWatcher) recordIDs(eventIDs []string) []any {
	pattern := objectIDPattern
	if w.storeProvider == datastore.ProviderPostgreSQL {
		pattern = uuidPattern
	}

	ids := make([]any, 0, len(eventIDs))

	for _, id := range eventIDs {
		if pattern.MatchString(id) {
			ids = append(ids, id)
		}
	}

	return ids
}

// startCancelSpan starts the span for the cancel writes and returns the first event. The span
// is linked to that event's trace when there is one.
func startCancelSpan(
	ctx context.Context,
	first *datastore.HealthEventWithStatus,
	open bool,
) (model.HealthEventWithStatus, trace.Span) {
	const spanName = "fault_quarantine.cancel_latest_quarantining_events"

	var firstEvent model.HealthEventWithStatus

	if open {
		parsed, err := eventutil.ParseHealthEventFromEvent(first.RawEvent)
		if err != nil {
			slog.WarnContext(ctx, "Cannot read the first event of the cancelled session", "error", err)
		} else {
			firstEvent = parsed
		}
	}

	if firstEvent.HealthEvent == nil {
		_, span := tracing.StartSpan(ctx, spanName)
		return firstEvent, span
	}

	var spanIDs map[string]string
	if firstEvent.HealthEventStatus != nil {
		spanIDs = firstEvent.HealthEventStatus.GetSpanIds()
	}

	_, span := tracing.StartSpanWithLinkFromTraceContext(
		context.Background(),
		tracing.TraceIDFromMetadata(firstEvent.HealthEvent.GetMetadata()),
		tracing.ParentSpanID(spanIDs, tracing.ServicePlatformConnector),
		spanName)

	return firstEvent, span
}

// cancelEvents marks the events matching the filter Cancelled. The MongoDB driver doesn't retry
// a multi-document update, so a primary election fails it once and it's retried here. The
// filter only takes Quarantined or AlreadyQuarantined events, so running it again is safe.
func (w *EventWatcher) cancelEvents(ctx context.Context, filter query.Condition) (*client.UpdateResult, error) {
	update := map[string]any{
		"$set": map[string]any{
			"healtheventstatus.nodequarantined": string(model.Cancelled),
		},
	}

	var updateResult *client.UpdateResult

	err := retryLiveRecoveryStoreOperation(ctx, func() error {
		var updateErr error

		updateResult, updateErr = w.databaseClient.UpdateManyDocuments(ctx, query.New().Build(filter), update)

		return updateErr
	})

	return updateResult, err
}

func emitCancelledRemediationDuration(nodeName string, first model.HealthEventWithStatus) {
	if first.HealthEvent.GetGeneratedTimestamp() == nil {
		slog.Warn("Cannot emit remediation duration: generatedTimestamp missing in latest event", "node", nodeName)
		return
	}

	EmitRemediationDuration(
		nodeName,
		model.GetEffectiveAction(first.HealthEvent).String(),
		first.HealthEvent.GetGeneratedTimestamp().AsTime(),
		timestampToTimePtr(first.HealthEventStatus.GetQuarantineFinishTimestamp()),
		timestampToTimePtr(first.HealthEventStatus.GetDrainFinishTimestamp()),
	)
}

func timestampToTimePtr(ts *timestamppb.Timestamp) *time.Time {
	if ts == nil {
		return nil
	}

	t := ts.AsTime()

	return &t
}
