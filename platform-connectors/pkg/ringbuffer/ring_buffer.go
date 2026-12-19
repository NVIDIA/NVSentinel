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

package ringbuffer

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/otel/trace"
	"golang.org/x/sync/semaphore"
	"k8s.io/client-go/util/workqueue"

	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/platform-connectors/pkg/connectors"
)

const (
	// Default retry configuration for production use
	// Retry 1: 500ms, Retry 2: 1.5s, Retry 3: 3s (total ~5s to 4th attempt)
	DefaultBaseDelay = 500 * time.Millisecond
	DefaultMaxDelay  = 3 * time.Second
)

// QueuedHealthEvents carries health events and the trace context from the gRPC handler
// so store and K8s connectors can continue the same trace.
type QueuedHealthEvents struct {
	Events            *protos.HealthEvents
	ParentSpanContext trace.SpanContext
	// BatchKey is the idempotency key prefix the store connector gives the
	// batch on its first write attempt. It stays on the batch, so a retried
	// insert stores each event once.
	BatchKey string
	// Connection is the connection that sent the batch, from the context of
	// the request (see connectors.Connection), for the Kubernetes store
	// connector.
	Connection uint64
	// EnqueuedAt is local to this process. The writer can share a read only with reports
	// that were already queued when the read started.
	EnqueuedAt time.Time
	slot       *semaphore.Weighted

	// Only UID-bound NodeHealth reports wait for an individual write receipt.
	request    context.Context
	completion chan error
}

func NewQueuedHealthEvents(events *protos.HealthEvents) *QueuedHealthEvents {
	return &QueuedHealthEvents{Events: events, ParentSpanContext: trace.SpanContext{}}
}

// ProcessingContext lets cancellation stop a write or retry without releasing
// this item's place in the ordered queue until its worker has actually returned.
func (item *QueuedHealthEvents) ProcessingContext(parent context.Context) (context.Context, context.CancelFunc) {
	if item.request == nil {
		return parent, func() {}
	}

	ctx, cancel := context.WithCancel(parent)
	stop := context.AfterFunc(item.request, cancel)

	if item.request.Err() != nil {
		cancel()
	}

	return ctx, func() {
		stop()
		cancel()
	}
}

type RingBuffer struct {
	waitForTargetUID     bool
	shutdownMu           sync.Mutex
	ringBufferIdentifier string
	healthMetricQueue    workqueue.TypedRateLimitingInterface[*QueuedHealthEvents]
	ctx                  context.Context
	baseDelay            time.Duration
	maxDelay             time.Duration
	retries              prometheus.Counter
}

type Option func(*config)

type config struct {
	baseDelay time.Duration
	maxDelay  time.Duration
}

func WithRetryConfig(baseDelay, maxDelay time.Duration) Option {
	return func(c *config) {
		c.baseDelay = baseDelay
		c.maxDelay = maxDelay
	}
}

func NewRingBuffer(ringBufferName string, ctx context.Context, opts ...Option) *RingBuffer {
	cfg := &config{
		baseDelay: DefaultBaseDelay,
		maxDelay:  DefaultMaxDelay,
	}
	for _, opt := range opts {
		opt(cfg)
	}

	workqueue.SetProvider(prometheusMetricsProvider{})

	rateLimiter := workqueue.NewTypedItemExponentialFailureRateLimiter[*QueuedHealthEvents](
		cfg.baseDelay,
		cfg.maxDelay,
	)

	queue := workqueue.NewTypedRateLimitingQueueWithConfig(
		rateLimiter,
		workqueue.TypedRateLimitingQueueConfig[*QueuedHealthEvents]{
			Name: ringBufferName,
		},
	)

	return &RingBuffer{
		ringBufferIdentifier: ringBufferName,
		healthMetricQueue:    queue,
		ctx:                  ctx,
		baseDelay:            cfg.baseDelay,
		maxDelay:             cfg.maxDelay,
		retries:              retriesCounter(ringBufferName),
	}
}

// RetryDelays returns the first and the longest delay of the backoff the
// buffer was configured with, for a connector that holds a failed batch and
// retries it in place instead of requeueing it.
func (rb *RingBuffer) RetryDelays() (time.Duration, time.Duration) {
	return rb.baseDelay, rb.maxDelay
}

// CountRetry counts one in-place retry in the buffer's retries metric, the
// series AddRateLimited counts a requeue in.
func (rb *RingBuffer) CountRetry() {
	rb.retries.Inc()
}

func (rb *RingBuffer) Enqueue(item *QueuedHealthEvents) {
	rb.healthMetricQueue.Add(item)
}

// Limits reserves space for one batch in each of the named queues before the pipeline
// changes deduplication state or any connector receives the batch. Queues drain independently.
type Limits []queueLimit

type queueLimit struct {
	queue *RingBuffer
	slots *semaphore.Weighted
}

// Add limits acknowledged batches, including the one being written or retried.
func (l *Limits) Add(queue *RingBuffer, capacity int) {
	*l = append(*l, queueLimit{queue: queue, slots: semaphore.NewWeighted(int64(capacity))})
}

// Reserve takes the slots in a fixed order. A cancelled request returns all its slots
// without submitting a partial batch. On success each queue releases its own slot.
func (l Limits) Reserve(ctx context.Context) (context.Context, error) {
	if len(l) == 0 {
		return ctx, nil
	}

	// A socket publisher can have no deadline. Return a retryable error before
	// a stalled write holds the monitor beyond its liveness probe window.
	wait, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	for i, limit := range l {
		if err := limit.slots.Acquire(wait, 1); err != nil {
			l[:i].Release()

			return ctx, fmt.Errorf("wait for %s queue: %w", limit.queue.ringBufferIdentifier, err)
		}

		ctx = context.WithValue(ctx, limit.queue, limit.slots)
	}

	return ctx, nil
}

// Release gives back a reservation if the caller abandons the batch before dispatch.
// After dispatch only the queues can release their own slots.
func (l Limits) Release() {
	for _, limit := range l {
		limit.slots.Release(1)
	}
}

// ReleaseQueue gives back the reservation for a single queue when its batch is
// skipped before dispatch.
func (l Limits) ReleaseQueue(queue connectors.Connector) {
	rb, ok := queue.(*RingBuffer)
	if !ok || rb == nil {
		return
	}

	for _, limit := range l {
		if limit.queue == rb {
			limit.slots.Release(1)
		}
	}
}

// EnableTargetUIDCompletion configures a NodeHealth queue before it starts.
func (rb *RingBuffer) EnableTargetUIDCompletion() {
	rb.waitForTargetUID = true
}

// ProcessBatch queues the batch with its trace context. Only UID-bound reports
// on a NodeHealth queue require confirmation of the actual write.
func (rb *RingBuffer) ProcessBatch(ctx context.Context, he *protos.HealthEvents) error {
	slot, _ := ctx.Value(rb).(*semaphore.Weighted)

	item := &QueuedHealthEvents{
		EnqueuedAt:        time.Now(),
		slot:              slot,
		Events:            he,
		ParentSpanContext: trace.SpanContextFromContext(ctx),
		Connection:        connectors.Connection(ctx),
	}
	if rb.waitForTargetUID && slices.ContainsFunc(he.GetEvents(), hasTargetUID) {
		return rb.enqueueAndWait(ctx, item)
	}

	rb.Enqueue(item)

	return nil
}

func hasTargetUID(event *protos.HealthEvent) bool {
	_, marked := event.GetMetadata()[model.MetadataTargetNodeUID]

	return marked
}

func (rb *RingBuffer) enqueueAndWait(ctx context.Context, item *QueuedHealthEvents) error {
	// A client without a deadline must not hold the queue indefinitely.
	wait, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	item.request = wait
	item.completion = make(chan error, 1)

	// Add silently ignores items after shutdown. Serialize the check and Add
	// so each reservation has exactly one owner, even as the queue stops.
	rb.shutdownMu.Lock()
	if rb.healthMetricQueue.ShuttingDown() {
		rb.shutdownMu.Unlock()

		if item.slot != nil {
			item.slot.Release(1)
		}

		return errors.New("NodeHealth queue stopped")
	}

	rb.Enqueue(item)
	rb.shutdownMu.Unlock()

	select {
	case err := <-item.completion:
		return err
	case <-wait.Done():
		return wait.Err()
	case <-rb.ctx.Done():
		return rb.ctx.Err()
	}
}

func (rb *RingBuffer) Dequeue() (*QueuedHealthEvents, bool) {
	healthEvents, quit := rb.healthMetricQueue.Get()
	if quit {
		slog.InfoContext(rb.ctx, "Queue signaled shutdown")
		return nil, true
	}

	slog.InfoContext(rb.ctx, "Successfully got item", "healthEvents", healthEvents.Events)

	if errors.Is(rb.ctx.Err(), context.Canceled) {
		slog.InfoContext(rb.ctx, "Context cancelled, signaling quit")
		rb.Discard(healthEvents)

		return nil, true
	}

	return healthEvents, false
}

func (rb *RingBuffer) HealthMetricEleProcessingCompleted(data *QueuedHealthEvents) {
	rb.Complete(data, nil)
}

// Complete releases the reservation and reports the terminal outcome. The
// buffered send cannot stall the worker if the caller has already left.
func (rb *RingBuffer) Complete(data *QueuedHealthEvents, err error) {
	rb.healthMetricQueue.Forget(data)
	rb.healthMetricQueue.Done(data)

	if data.slot != nil {
		data.slot.Release(1)
	}

	if data.completion != nil {
		data.completion <- err
	}
}

// Discard releases an unsuccessful item permanently. It does not requeue it.
func (rb *RingBuffer) Discard(data *QueuedHealthEvents) {
	rb.Complete(data, context.Canceled)
}

// DiscardRemaining releases receipts and slots when the NodeHealth worker exits early.
func (rb *RingBuffer) DiscardRemaining() {
	rb.ShutDownHealthMetricQueue()

	for {
		data, quit := rb.healthMetricQueue.Get()
		if quit {
			return
		}

		rb.Discard(data)
	}
}

func (rb *RingBuffer) AddRateLimited(data *QueuedHealthEvents) {
	rb.healthMetricQueue.AddRateLimited(data)
	rb.healthMetricQueue.Done(data)
}

func (rb *RingBuffer) NumRequeues(data *QueuedHealthEvents) int {
	return rb.healthMetricQueue.NumRequeues(data)
}

// ShutDownHealthMetricQueue stops the buffer taking new batches. Dequeue
// keeps returning the batches already queued and reports the shutdown once
// the queue is empty, so the loop draining the buffer returns only after it
// has processed them; a caller that needs them processed waits for that loop.
// It does not wait itself, because a batch the loop holds while it retries a
// write would keep ShutDownWithDrain waiting with no bound.
func (rb *RingBuffer) ShutDownHealthMetricQueue() {
	rb.shutdownMu.Lock()
	defer rb.shutdownMu.Unlock()

	rb.healthMetricQueue.ShutDown()
}

func (rb *RingBuffer) CurrentLength() int {
	return rb.healthMetricQueue.Len()
}
