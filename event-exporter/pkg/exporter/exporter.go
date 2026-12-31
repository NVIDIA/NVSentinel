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

package exporter

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"k8s.io/apimachinery/pkg/util/wait"

	"github.com/nvidia/nvsentinel/commons/pkg/celevent"
	"github.com/nvidia/nvsentinel/commons/pkg/eventutil"
	"github.com/nvidia/nvsentinel/commons/pkg/tracing"
	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	pb "github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/event-exporter/pkg/config"
	"github.com/nvidia/nvsentinel/event-exporter/pkg/metrics"
	"github.com/nvidia/nvsentinel/event-exporter/pkg/sink"
	"github.com/nvidia/nvsentinel/event-exporter/pkg/transformer"
	"github.com/nvidia/nvsentinel/store-client/pkg/client"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
	"github.com/nvidia/nvsentinel/store-client/pkg/query"
)

const storeCloseTimeout = 10 * time.Second

// errMaxEventsReached stops the paged read of the backfill. It is not a failure.
var errMaxEventsReached = errors.New("backfill reached max_events")

// OpenStoreFunc opens the store that the backfill reads. The exporter closes it after the backfill.
type OpenStoreFunc func(ctx context.Context) (datastore.DataStore, error)

type HealthEventsExporter struct {
	cfg            *config.Config
	openStore      OpenStoreFunc
	source         client.ChangeStreamWatcher
	transformer    transformer.EventTransformer
	sink           sink.EventSink
	hasResumeToken bool
	workers        int
	// filter is nil when no expression is configured, meaning export everything.
	filter *celevent.Filter
}

func New(
	cfg *config.Config,
	openStore OpenStoreFunc,
	source client.ChangeStreamWatcher,
	transformer transformer.EventTransformer,
	sink sink.EventSink,
	hasResumeToken bool,
	workers int,
) (*HealthEventsExporter, error) {
	filter, err := cfg.Exporter.Filter.Compile()
	if err != nil {
		return nil, fmt.Errorf("compile filter expression: %w", err)
	}

	metrics.PreInitialize(cfg.Exporter.FailureHandling.SkipStatusCodes)

	return &HealthEventsExporter{
		cfg:            cfg,
		openStore:      openStore,
		source:         source,
		transformer:    transformer,
		sink:           sink,
		hasResumeToken: hasResumeToken,
		workers:        workers,
		filter:         filter,
	}, nil
}

// shouldExport reports whether an event passes the configured filter.
//
// It fails open: an evaluation error exports the event and increments a counter, because
// dropping events on a filter bug is silent data loss, while exporting an extra event is
// merely noise the sink already tolerates.
func (e *HealthEventsExporter) shouldExport(ctx context.Context, event *pb.HealthEvent) bool {
	if e.filter == nil {
		return true
	}

	matched, err := e.filter.Matches(event)
	if err != nil {
		slog.WarnContext(ctx, "Filter evaluation failed, exporting event",
			"error", err, "checkName", event.GetCheckName())
		metrics.FilterErrors.Inc()

		return true
	}

	if !matched {
		metrics.EventsFiltered.Inc()
	}

	return matched
}

func (e *HealthEventsExporter) Run(ctx context.Context) error {
	switch {
	case e.cfg.Exporter.Backfill.Enabled && !e.hasResumeToken:
		slog.InfoContext(ctx, "Backfill enabled and no resume token found - running historical backfill",
			"maxAge", e.cfg.Exporter.Backfill.GetMaxAge(),
			"maxEvents", e.cfg.Exporter.Backfill.MaxEvents)

		if err := e.runBackfill(ctx); err != nil {
			slog.ErrorContext(ctx, "Failed to run backfill", "error", err)
			return fmt.Errorf("backfill: %w", err)
		}

		slog.InfoContext(ctx, "Backfill complete")
	case e.cfg.Exporter.Backfill.Enabled && e.hasResumeToken:
		slog.InfoContext(ctx, "Backfill enabled but resume token exists - skipping backfill (already initialized)")
	default:
		slog.InfoContext(ctx, "Backfill disabled in configuration")
	}

	slog.InfoContext(ctx, "Starting event stream")

	e.source.Start(ctx)

	return e.streamEvents(ctx)
}

func (e *HealthEventsExporter) runBackfill(ctx context.Context) error {
	ctx, span := tracing.StartSpan(ctx, "event_exporter.backfill")
	defer span.End()

	startTime := time.Now().UTC()
	backfillStart := startTime.Add(-e.cfg.Exporter.Backfill.GetMaxAge())

	slog.InfoContext(ctx, "Starting backfill",
		"backfillStart", backfillStart, "maxAge", e.cfg.Exporter.Backfill.GetMaxAge())

	metrics.BackfillInProgress.Set(1)
	defer metrics.BackfillInProgress.Set(0)

	store, err := e.openStore(ctx)
	if err != nil {
		tracing.RecordError(span, err)
		span.SetAttributes(
			attribute.String("event_exporter.backfill.status", "failed"),
			attribute.String("event_exporter.error.type", "backfill_store_error"),
			attribute.String("event_exporter.error.message", err.Error()),
		)
		slog.ErrorContext(ctx, "Failed to open the backfill store", "error", err)

		return fmt.Errorf("open backfill store: %w", err)
	}

	defer closeBackfillStore(ctx, store)

	count, err := e.processBackfillEvents(ctx, store.HealthEventStore(), backfillStart, startTime)
	if err != nil {
		span.SetAttributes(
			attribute.String("event_exporter.backfill.status", "partial_success"),
			attribute.Int("event_exporter.backfill.events_processed", count),
			attribute.String("event_exporter.error.type", "backfill_process_error"),
			attribute.String("event_exporter.error.message", err.Error()),
		)
		tracing.RecordError(span, err)
		slog.ErrorContext(ctx, "Failed to process backfill events", "error", err)

		return fmt.Errorf("process backfill events: %w", err)
	}

	metrics.BackfillDuration.Observe(time.Since(startTime).Seconds())
	slog.InfoContext(ctx, "Backfill complete", "events", count)

	return nil
}

// closeBackfillStore uses its own deadline, because ctx can already be cancelled.
func closeBackfillStore(ctx context.Context, store datastore.DataStore) {
	closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), storeCloseTimeout)
	defer cancel()

	if err := store.Close(closeCtx); err != nil {
		slog.WarnContext(ctx, "Failed to close the backfill store", "error", err)
	}
}

// processBackfillEvents exports the events created in [start, end), oldest first, and returns the
// number of processed events. It reads each page with a new query and publishes only after the page
// is in memory. A slow or unavailable sink can hold one page for longer than MongoDB keeps an idle
// cursor open, so one cursor for the whole backfill can fail before its end.
func (e *HealthEventsExporter) processBackfillEvents(
	ctx context.Context, store datastore.HealthEventStore, start, end time.Time,
) (int, error) {
	ctx, span := tracing.StartSpan(ctx, "event_exporter.backfill.process")
	defer span.End()

	backfill := e.cfg.Exporter.Backfill

	if backfill.MaxEvents <= 0 {
		err := fmt.Errorf("invalid MaxEvents value %d: must be positive", backfill.MaxEvents)

		tracing.RecordError(span, err)
		span.SetAttributes(
			attribute.String("event_exporter.error.type", "invalid_max_events_value"),
			attribute.String("event_exporter.error.message", err.Error()),
		)

		return 0, err
	}

	pageSize := min(backfill.GetBatchSize(), backfill.MaxEvents)

	span.SetAttributes(
		attribute.String("event_exporter.backfill.query.start", start.Format(time.RFC3339)),
		attribute.String("event_exporter.backfill.query.end", end.Format(time.RFC3339)),
		attribute.Int("event_exporter.backfill.query.max_events", backfill.MaxEvents),
		attribute.Int("event_exporter.backfill.query.batch_size", pageSize),
	)

	var rateLimiter *time.Ticker

	if backfill.RateLimit > 0 {
		rateLimiter = time.NewTicker(time.Second / time.Duration(backfill.RateLimit))
		defer rateLimiter.Stop()
	} else {
		slog.InfoContext(ctx, "Rate limiting disabled for backfill (RateLimit=0)")
	}

	read, count := 0, 0
	window := query.New().Build(query.And(query.Gte("createdAt", start), query.Lt("createdAt", end)))

	err := store.FindHealthEventsByQueryBatched(ctx, window, pageSize,
		func(page []datastore.HealthEventWithStatus) error {
			for i := range page {
				processed, err := e.processBackfillEvent(ctx, page[i].RawEvent, rateLimiter)
				count += processed

				if err != nil {
					return err
				}

				read++
				if read == backfill.MaxEvents {
					return errMaxEventsReached
				}
			}

			return nil
		})
	if errors.Is(err, errMaxEventsReached) {
		slog.InfoContext(ctx, "Backfill reached max_events", "maxEvents", backfill.MaxEvents)

		err = nil
	}

	span.SetAttributes(attribute.Int("event_exporter.backfill.events_processed", count))

	if err != nil {
		tracing.RecordError(span, err)

		return count, err
	}

	return count, nil
}

// processBackfillEvent publishes one stored event and returns the number of processed events. An
// event that cannot be decoded, or that the filter drops, returns 0 without an error.
func (e *HealthEventsExporter) processBackfillEvent(
	ctx context.Context, rawEvent datastore.Event, rateLimiter *time.Ticker,
) (int, error) {
	if err := ctx.Err(); err != nil {
		slog.ErrorContext(ctx, "Context done", "error", err)
		return 0, err
	}

	healthEventWithStatus, err := eventutil.ParseHealthEventFromEvent(rawEvent)
	if err != nil {
		slog.ErrorContext(ctx, "Failed to decode backfill event", "error", err)
		recordBackfillError(ctx, "decode_backfill_event_error", err)

		return 0, nil
	}

	if !e.shouldExport(ctx, healthEventWithStatus.HealthEvent) {
		return 0, nil
	}

	processed, err := e.publishBackfillEvent(ctx, healthEventWithStatus.HealthEvent)
	if err != nil {
		slog.ErrorContext(ctx, "Failed to publish backfill event", "error", err)
		recordBackfillError(ctx, "publish_event_error", err)

		return processed, err
	}

	if err := waitForRateLimit(ctx, rateLimiter); err != nil {
		recordBackfillError(ctx, "wait_for_rate_limit_error", err)

		return processed, fmt.Errorf("wait for rate limit: %w", err)
	}

	return processed, nil
}

// recordBackfillError adds an error of one event to the span of the backfill.
func recordBackfillError(ctx context.Context, errorType string, err error) {
	span := trace.SpanFromContext(ctx)

	tracing.RecordError(span, err)
	span.AddEvent(errorType, trace.WithAttributes(
		attribute.String("event_exporter.error.type", errorType),
		attribute.String("event_exporter.error.message", err.Error()),
	))
}

// waitForRateLimit waits for the next tick. A nil rateLimiter means no rate limit.
func waitForRateLimit(ctx context.Context, rateLimiter *time.Ticker) error {
	if rateLimiter == nil {
		return ctx.Err()
	}

	select {
	case <-ctx.Done():
		slog.ErrorContext(ctx, "Context done", "error", ctx.Err())
		return ctx.Err()
	case <-rateLimiter.C:
		return nil
	}
}

func (e *HealthEventsExporter) streamEvents(ctx context.Context) error {
	numWorkers := e.workers
	if numWorkers <= 0 {
		numWorkers = 1
	}

	slog.InfoContext(ctx, "Starting event stream", "workers", numWorkers)

	return e.streamEventsConcurrent(ctx, numWorkers)
}

// streamEventsConcurrent dispatches events to a worker pool for parallel publishing.
// Resume tokens are advanced in order via a sequenceTracker.
func (e *HealthEventsExporter) streamEventsConcurrent(ctx context.Context, numWorkers int) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	pool := newWorkerPool(numWorkers, e.processEvent, e.source, cancel)

	// Run the worker pool in a separate goroutine.
	// It blocks until all workers finish and the token writer drains.
	poolErrCh := make(chan error, 1)

	go func() {
		poolErrCh <- pool.run(ctx)
	}()

	// Consumer loop: read events, unmarshal, and dispatch to workers.
	var seq uint64

	consumeErr := e.consumeAndDispatch(ctx, pool, &seq)

	pool.closeDispatch()

	// Wait for the pool to finish processing in-flight items
	poolErr := <-poolErrCh

	// When the pool triggers cancellation (e.g., publish failure), consumeErr
	// is just context.Canceled — prefer poolErr which has the root cause.
	if poolErr != nil {
		return fmt.Errorf("worker pool: %w", poolErr)
	}

	if consumeErr != nil {
		return fmt.Errorf("event consumer: %w", consumeErr)
	}

	return nil
}

func (e *HealthEventsExporter) consumeAndDispatch(
	ctx context.Context, pool *workerPool, seq *uint64,
) error {
	for {
		select {
		case <-ctx.Done():
			slog.InfoContext(ctx, "Context done", "error", ctx.Err())
			return ctx.Err()

		case healthEvent, ok := <-e.source.Events():
			if !ok {
				slog.InfoContext(ctx, "Event channel closed, finishing in-flight events")
				return nil
			}

			metrics.EventsReceived.Inc()

			*seq++

			if !pool.dispatch(ctx, workItem{
				seq:         *seq,
				event:       healthEvent,
				resumeToken: healthEvent.GetResumeToken(),
			}) {
				return ctx.Err()
			}
		}
	}
}

// processEvent handles a single change stream event: unmarshal, skip if
// invalid, or publish. Returns nil for skipped events (unmarshal errors,
// nil documents, events that the sink rejected) so the token writer advances the resume token. Returns
// a non-nil error only for fatal publish failures.
func (e *HealthEventsExporter) processEvent(ctx context.Context, rawEvent client.Event) error {
	healthEventWithStatus, err := unmarshalHealthEventWithStatus(ctx, rawEvent)
	if err != nil {
		slog.WarnContext(ctx, "Failed to unmarshal event", "error", err)
		metrics.TransformErrors.Inc()

		return nil
	}

	if healthEventWithStatus.HealthEvent == nil {
		slog.DebugContext(ctx, "Skipping nil health event")
		return nil
	}

	// Returning nil marks the sequence completed, so the resume token still advances past a
	// filtered event. Skipping without completing would stall the token behind it.
	if !e.shouldExport(ctx, healthEventWithStatus.HealthEvent) {
		return nil
	}

	traceID := tracing.TraceIDFromMetadata(healthEventWithStatus.HealthEvent.GetMetadata())
	parentSpanID := tracing.ParentSpanID(healthEventWithStatus.HealthEventStatus.SpanIds, tracing.ServicePlatformConnector)

	ctx, span := tracing.StartSpanWithLinkFromTraceContext(ctx, traceID, parentSpanID, "event_exporter.process_event")
	defer span.End()

	err = e.publishWithRetry(ctx, healthEventWithStatus.HealthEvent)

	var rejected *rejectedError
	if errors.As(err, &rejected) {
		logSkippedStreamEvent(ctx, rejected, rawEvent, healthEventWithStatus.HealthEvent)

		return nil
	}

	return err
}

func (e *HealthEventsExporter) publishWithRetry(ctx context.Context, event *pb.HealthEvent) error {
	ctx, span := tracing.StartSpan(ctx, "event_exporter.publish_with_retry")
	defer span.End()

	cloudEvent, transformErr := e.transformer.Transform(ctx, event)
	if transformErr != nil {
		tracing.RecordError(span, transformErr)
		span.SetAttributes(
			attribute.String("event_exporter.error.type", "transform_error"),
			attribute.String("event_exporter.error.message", transformErr.Error()),
		)
		metrics.TransformErrors.Inc()
		slog.ErrorContext(ctx, "Failed to transform event", "error", transformErr)

		return fmt.Errorf("transform event: %w", transformErr)
	}

	startTime := time.Now()
	attempt := 0

	backoffConfig := wait.Backoff{
		Steps:    e.cfg.Exporter.FailureHandling.MaxRetries + 1,
		Duration: e.cfg.Exporter.FailureHandling.GetInitialBackoff(),
		Factor:   e.cfg.Exporter.FailureHandling.BackoffMultiplier,
		Jitter:   0.1,
		Cap:      e.cfg.Exporter.FailureHandling.GetMaxBackoff(),
	}

	// DelayFunc keeps returning the jittered Cap once it is reached, while ExponentialBackoff
	// would stop retrying there. The condition below enforces MaxRetries.
	err := backoffConfig.DelayFunc().Until(ctx, true, true, func(ctx context.Context) (bool, error) {
		if attempt > 0 {
			slog.InfoContext(ctx, "Publish failed, retrying", "attempt", attempt)
		}

		publishErr := e.sink.Publish(ctx, cloudEvent)
		if publishErr == nil {
			slog.DebugContext(ctx, "Publish succeeded", "attempt", attempt)
			metrics.PublishDuration.Observe(time.Since(startTime).Seconds())
			metrics.EventsPublished.WithLabelValues(metrics.StatusSuccess).Inc()

			return true, nil
		}

		if rejected := e.asRejection(publishErr); rejected != nil {
			return false, rejected
		}

		attempt++
		slog.WarnContext(ctx, "Publish failed, retrying",
			"attempt", attempt,
			"maxRetries", e.cfg.Exporter.FailureHandling.MaxRetries,
			"error", publishErr)

		if attempt > e.cfg.Exporter.FailureHandling.MaxRetries {
			return false, wait.ErrorInterrupted(nil)
		}

		return false, nil
	})

	var rejected *rejectedError
	if errors.As(err, &rejected) {
		tracing.RecordError(span, rejected)
		span.SetAttributes(attribute.String("event_exporter.publish.failed_reason", "rejected_by_sink"))
		metrics.EventsRejected.WithLabelValues(strconv.Itoa(rejected.status)).Inc()

		return rejected
	}

	if err != nil {
		tracing.RecordError(span, err)
		span.SetAttributes(
			attribute.String("event_exporter.publish.failed_reason", "max_retries_exceeded"),
			attribute.String("event_exporter.error.type", "publish_failed"),
			attribute.String("event_exporter.error.message", err.Error()),
		)

		metrics.PublishErrors.WithLabelValues("max_retries_exceeded").Inc()
		metrics.EventsPublished.WithLabelValues(metrics.StatusFailure).Inc()
		slog.ErrorContext(ctx, "Publish failed after max retries", "error", err)

		return fmt.Errorf("publish failed after %d retries: %w", e.cfg.Exporter.FailureHandling.MaxRetries, err)
	}

	return nil
}

func unmarshalHealthEventWithStatus(ctx context.Context, event client.Event) (model.HealthEventWithStatus, error) {
	var healthEventWithStatus model.HealthEventWithStatus
	if err := event.UnmarshalDocument(&healthEventWithStatus); err != nil {
		slog.ErrorContext(ctx, "Failed to unmarshal document", "error", err)
		return healthEventWithStatus, fmt.Errorf("unmarshal document: %w", err)
	}

	return healthEventWithStatus, nil
}
