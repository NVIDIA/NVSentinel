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

// Package nodehealth is the store connector of Kubernetes mode (ADR-067). It writes each batch to the
// NodeHealth objects of its nodes through the kubernetes datastore provider. The deployment platform
// connector writes before it replies. The DaemonSet writes from its queue and
// replies first unless the report specifies a target Node UID.
package nodehealth

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nvidia/nvsentinel/commons/pkg/auditlogger"
	"github.com/nvidia/nvsentinel/commons/pkg/tracing"
	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	pb "github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/platform-connectors/pkg/connectors"
	"github.com/nvidia/nvsentinel/platform-connectors/pkg/kubeconfig"
	"github.com/nvidia/nvsentinel/platform-connectors/pkg/ringbuffer"
	k8sstore "github.com/nvidia/nvsentinel/store-client/pkg/datastore/providers/kubernetes"
)

var (
	errGuardExcluded = errors.New("UID-bound health event is excluded from NodeHealth storage")

	writes = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "platform_connector_nodehealth_writes_total",
		Help: "Writes of NodeHealth objects, by node and reason (open, change, clear, report_again, " +
			"force_publish). A write with more than one reason counts once for each.",
	}, []string{"node", "reason"})

	rejectedFaults = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "platform_connector_nodehealth_rejected_faults_total",
		Help: "Attempts to open a new fault in a full NodeHealth object, one count for each attempt. The " +
			"deployment platform connector replies RESOURCE_EXHAUSTED, so that the monitor sends the batch again. " +
			"The DaemonSet retries the batch until its retries run out.",
	})

	droppedFaults = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "platform_connector_nodehealth_dropped_faults_total",
		Help: "New faults that the DaemonSet dropped, one count for each fault. The NodeHealth object was still " +
			"full when the retries of the DaemonSet ran out or its loop stopped. The DaemonSet writes no record " +
			"of these faults.",
	})

	// New registers the metrics above, so a database install, which imports this package but builds no
	// Connector, exports none of them.
	registerMetrics sync.Once
)

// Connector writes batches to NodeHealth objects.
type Connector struct {
	writer *k8sstore.Writer
	// ringBuffer is the queue that the DaemonSet loop drains, nil in the deployment role.
	ringBuffer *ringbuffer.RingBuffer
	maxRetries int
	// retryWindow keeps a failed batch in the DaemonSet loop, once maxRetries are used, until this time has passed
	// since its first attempt.
	retryWindow time.Duration
}

// Initialize returns a Connector that writes with a Kubernetes client rate limited to qps and burst. It checks
// that the installed NodeHealth CRD has each field of spec, because helm upgrade does not update CRDs.
func Initialize(
	ctx context.Context, ringBuffer *ringbuffer.RingBuffer, kubeconfigPath string, qps float32, burst int,
	copyIdleTime time.Duration, maxRetries int, retryWindow time.Duration,
) (*Connector, error) {
	cfg, err := kubeconfig.Load(kubeconfigPath)
	if err != nil {
		return nil, err
	}

	cfg.QPS, cfg.Burst = qps, burst
	cfg.Wrap(func(rt http.RoundTripper) http.RoundTripper {
		return auditlogger.NewAuditingRoundTripper(rt)
	})

	c, err := k8sstore.NewClient(cfg)
	if err != nil {
		return nil, err
	}

	if err := k8sstore.CheckCRD(ctx, c, "spec"); err != nil {
		return nil, err
	}

	slog.InfoContext(ctx, "Initialized the Kubernetes store connector", "copyIdleTime", copyIdleTime,
		"maxRetries", maxRetries, "retryWindow", retryWindow)

	connector := New(k8sstore.NewWriter(c, copyIdleTime), ringBuffer, maxRetries)
	connector.retryWindow = retryWindow

	return connector, nil
}

// New returns a Connector that writes with writer. ringBuffer is nil in the deployment role.
func New(writer *k8sstore.Writer, ringBuffer *ringbuffer.RingBuffer, maxRetries int) *Connector {
	registerMetrics.Do(func() { prometheus.MustRegister(writes, rejectedFaults, droppedFaults) })

	if ringBuffer != nil {
		ringBuffer.EnableTargetUIDCompletion()
	}

	return &Connector{writer: writer, ringBuffer: ringBuffer, maxRetries: maxRetries}
}

// ProcessBatch writes one batch inside the request of the deployment platform connector, so the reply
// follows the write. If the batch fails, the reply is the first code in this list that applies:
//   - UNAVAILABLE: a read or a write failed, or the object of a node belongs to an earlier Node or to no
//     Node.
//   - RESOURCE_EXHAUSTED: a new fault waits for room in a full object.
//
// The monitor sends the batch again after each of these codes.
func (c *Connector) ProcessBatch(ctx context.Context, he *pb.HealthEvents) error {
	events, err := remediable(he.GetEvents())
	if err == nil {
		_, err = c.apply(ctx, connectors.Connection(ctx), events, time.Time{})
	}

	switch {
	case err == nil:
		return nil
	case errors.Is(err, k8sstore.ErrNoRoom):
		return status.Error(codes.ResourceExhausted, err.Error())
	default:
		return status.Error(codes.Unavailable, err.Error())
	}
}

// apply writes the events that can change the cluster, and counts what it wrote.
func (c *Connector) apply(
	ctx context.Context, conn uint64, events []*pb.HealthEvent, enqueuedAt time.Time,
) (k8sstore.Result, error) {
	result, err := c.writer.ApplyQueuedHealthEvents(ctx, conn, events, enqueuedAt)

	for _, write := range result.Writes {
		for _, reason := range write.Reasons {
			writes.WithLabelValues(write.Node, string(reason)).Inc()
		}
	}

	rejectedFaults.Add(float64(result.NoRoom))

	return result, err
}

// remediable returns the events that can change the cluster: EXECUTE_REMEDIATION. STORE_ONLY and
// STORE_AND_ANALYSE events must not change the cluster, and Kubernetes mode keeps no record of them. The
// server gives this connector the events as they are before the deduplication stage. So a wrong repeat mark
// of that stage cannot hide a fault.
func remediable(events []*pb.HealthEvent) ([]*pb.HealthEvent, error) {
	var selected []*pb.HealthEvent

	for _, event := range events {
		execute := event.GetProcessingStrategy() == pb.ProcessingStrategy_EXECUTE_REMEDIATION
		if uid, guarded := event.GetMetadata()[model.MetadataTargetNodeUID]; guarded &&
			(uid == "" || !execute ||
				(!event.GetIsHealthy() && !event.GetIsFatal() && !event.GetQuarantineOverrides().GetForce())) {
			return nil, errGuardExcluded
		}

		if execute {
			selected = append(selected, event)
		}
	}

	return selected, nil
}

// FetchAndProcessHealthMetric is the DaemonSet loop: it writes the queued batches in order until its queue
// is shut down and empty, or ctx ends.
func (c *Connector) FetchAndProcessHealthMetric(ctx context.Context) {
	stop := context.AfterFunc(ctx, c.ringBuffer.ShutDownHealthMetricQueue)
	defer stop()
	defer c.ringBuffer.DiscardRemaining()

	for {
		select {
		case <-ctx.Done():
			if queued := c.ringBuffer.CurrentLength(); queued > 0 {
				slog.ErrorContext(ctx, "Context canceled with batches still queued, dropping them permanently",
					"batchCount", queued)
			}

			return
		default:
			item, quit := c.ringBuffer.Dequeue()
			if quit {
				slog.InfoContext(ctx, "Queue signaled shutdown, exiting the Kubernetes store loop")

				return
			}

			batchCtx, span := tracing.StartSpanWithLinkFromSpanContext(
				ctx, item.ParentSpanContext, "platform_connector.nodehealth.write_queued_batch")

			writeCtx, cancel := item.ProcessingContext(batchCtx)
			err := c.writeWithRetry(writeCtx, item)

			cancel()

			if err != nil {
				tracing.RecordError(span, err)
			}

			span.End()
			c.ringBuffer.Complete(item, err)
		}
	}
}

// Ordinary batches keep the writer's batch retry policy. A UID mismatch is
// permanent only for its node. Keep all events for that node together, in
// order, so a stale guard cannot leave a partial write on the replacement.
func retryGroups(events []*pb.HealthEvent) [][]*pb.HealthEvent {
	if len(events) < 2 || !slices.ContainsFunc(events, func(event *pb.HealthEvent) bool {
		_, guarded := event.GetMetadata()[model.MetadataTargetNodeUID]

		return guarded
	}) {
		return [][]*pb.HealthEvent{events}
	}

	var groups [][]*pb.HealthEvent

	index := make(map[string]int)

	for _, event := range events {
		node := event.GetNodeName()

		i, seen := index[node]
		if !seen {
			i = len(groups)
			index[node] = i

			groups = append(groups, nil)
		}

		groups[i] = append(groups[i], event)
	}

	return groups
}

type queuedWrites struct {
	pending [][]*pb.HealthEvent
	stale   []error
}

// Try every pending node before waiting. A stale node still fails the
// receipt after the other writes finish. As in the writer, a transient
// error takes precedence over ErrNoRoom for the retry window.
func (c *Connector) attempt(
	ctx context.Context, item *ringbuffer.QueuedHealthEvents, batch *queuedWrites,
) (int, error) {
	var (
		failed, full []error
		noRoom       int
	)

	retry := batch.pending[:0]

	for _, events := range batch.pending {
		if err := ctx.Err(); err != nil {
			return noRoom, fmt.Errorf("batch stopped: %w", err)
		}

		result, err := c.apply(ctx, item.Connection, events, item.EnqueuedAt)
		noRoom += result.NoRoom

		switch {
		case err == nil:
			continue
		case errors.Is(err, k8sstore.ErrTargetNodeUIDMismatch):
			batch.stale = append(batch.stale, err)
			continue
		case errors.Is(err, k8sstore.ErrNoRoom):
			full = append(full, err)
		default:
			failed = append(failed, err)
		}

		retry = append(retry, events)
	}

	batch.pending = retry

	if len(failed) > 0 {
		return noRoom, errors.Join(failed...)
	}

	return noRoom, errors.Join(full...)
}

// writeWithRetry writes one queued batch. It retries the pending writes in place with exponential
// backoff: maxRetries times, and until retryWindow after its first attempt. A batch that fails only because a new
// fault finds no room gets only the maxRetries retries.
//
// The loop holds the batch while it retries, so the batches of a monitor are written in the order that it sent
// them. After the last retry, or when ctx ends, it drops the batch. It counts the new faults that found no room at
// the last attempt. The events of the batch that it wrote stay written.
func (c *Connector) writeWithRetry(ctx context.Context, item *ringbuffer.QueuedHealthEvents) error {
	// Reject the whole batch before any write if a guard is ineligible.
	events, err := remediable(item.Events.GetEvents())
	if err != nil {
		return err
	}

	batch := queuedWrites{pending: retryGroups(events)}
	delay, maxDelay := c.ringBuffer.RetryDelays()
	first := time.Now()

	for retries := 0; ; retries++ {
		noRoom, err := c.attempt(ctx, item, &batch)
		if err == nil {
			return errors.Join(batch.stale...)
		}

		// A new fault that finds no room fails until a clear makes room, and the clears of the node wait behind this
		// batch. So for ErrNoRoom only the retry count applies.
		window := time.Since(first) < c.retryWindow && !errors.Is(err, k8sstore.ErrNoRoom)
		if (retries < c.maxRetries || window) && ctx.Err() == nil {
			slog.WarnContext(ctx, "Batch not written to NodeHealth objects, retrying it in place", "error", err,
				"retryCount", retries+1, "maxRetries", c.maxRetries, "retryWindow", c.retryWindow, "retryDelay", delay)
			c.ringBuffer.CountRetry()

			timer := time.NewTimer(delay)

			select {
			case <-ctx.Done():
				timer.Stop()
			case <-timer.C:
				delay = min(delay*2, maxDelay)

				continue
			}
		}

		// The new faults that found no room are dropped, also when another node of the batch failed.
		droppedFaults.Add(float64(noRoom))

		err = errors.Join(append(batch.stale, err)...)

		slog.ErrorContext(ctx, dropMessage(ctx), "error", err, "retryCount", retries, "maxRetries", c.maxRetries,
			"retryWindow", c.retryWindow, "eventCount", len(item.Events.GetEvents()))

		return fmt.Errorf("drop the batch after %d retries: %w", retries, err)
	}
}

// dropMessage says why the loop drops a batch: the loop stopped first, or the retries ran out.
func dropMessage(ctx context.Context) string {
	if ctx.Err() != nil {
		return "Stopped before the batch was written to NodeHealth objects, dropping its unwritten events permanently"
	}

	return "Max retries exceeded before the batch was written to NodeHealth objects, dropping its unwritten events " +
		"permanently"
}
