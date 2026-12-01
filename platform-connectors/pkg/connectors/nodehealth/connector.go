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
// connector writes before it replies. The DaemonSet replies first and writes from its queue, with retries.
package nodehealth

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nvidia/nvsentinel/commons/pkg/auditlogger"
	"github.com/nvidia/nvsentinel/commons/pkg/tracing"
	pb "github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/platform-connectors/pkg/connectors"
	"github.com/nvidia/nvsentinel/platform-connectors/pkg/kubeconfig"
	"github.com/nvidia/nvsentinel/platform-connectors/pkg/ringbuffer"
	k8sstore "github.com/nvidia/nvsentinel/store-client/pkg/datastore/providers/kubernetes"
)

var (
	writes = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "platform_connector_nodehealth_writes_total",
		Help: "Writes of NodeHealth objects, by node and reason (open, change, clear, report_again, " +
			"force_publish). A write with more than one reason counts once for each.",
	}, []string{"node", "reason"})

	rejectedFaults = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "platform_connector_nodehealth_rejected_faults_total",
		Help: "New faults that found no room in a full NodeHealth object, counted at each attempt. The " +
			"deployment platform connector rejects their batch with RESOURCE_EXHAUSTED; the DaemonSet tries it again.",
	})

	droppedFaults = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "platform_connector_nodehealth_dropped_faults_total",
		Help: "New faults that the DaemonSet dropped because a full NodeHealth object had no room for them, " +
			"when its retries ran out or its loop stopped",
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
}

// Initialize returns a Connector that writes with a Kubernetes client rate limited to qps and burst. It checks
// that the installed NodeHealth CRD has each field of spec, because helm upgrade does not update CRDs.
func Initialize(
	ctx context.Context, ringBuffer *ringbuffer.RingBuffer, kubeconfigPath string, qps float32, burst int,
	copyIdleTime time.Duration, maxRetries int,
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
		"maxRetries", maxRetries)

	return New(k8sstore.NewWriter(c, copyIdleTime), ringBuffer, maxRetries), nil
}

// New returns a Connector that writes with writer. ringBuffer is nil in the deployment role.
func New(writer *k8sstore.Writer, ringBuffer *ringbuffer.RingBuffer, maxRetries int) *Connector {
	registerMetrics.Do(func() { prometheus.MustRegister(writes, rejectedFaults, droppedFaults) })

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
	_, err := c.apply(ctx, connectors.Connection(ctx), he.GetEvents(), connectors.StrategiesBeforeDedup(ctx))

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
	ctx context.Context, conn uint64, events []*pb.HealthEvent, beforeDedup []pb.ProcessingStrategy,
) (k8sstore.Result, error) {
	result, err := c.writer.ApplyHealthEvents(ctx, conn, remediable(events, beforeDedup))

	for _, write := range result.Writes {
		for _, reason := range write.Reasons {
			writes.WithLabelValues(write.Node, string(reason)).Inc()
		}
	}

	rejectedFaults.Add(float64(result.NoRoom))

	return result, err
}

// remediable returns the events that can change the cluster: EXECUTE_REMEDIATION, as the pipeline left
// them before the deduplication stage. STORE_ONLY and STORE_AND_ANALYSE events must not change the cluster,
// and Kubernetes mode keeps no record of them. Without strategies from the pipeline, it reads the strategy
// of each event.
func remediable(events []*pb.HealthEvent, beforeDedup []pb.ProcessingStrategy) []*pb.HealthEvent {
	var selected []*pb.HealthEvent

	for i, event := range events {
		strategy := event.GetProcessingStrategy()
		if len(beforeDedup) == len(events) {
			strategy = beforeDedup[i]
		}

		if strategy == pb.ProcessingStrategy_EXECUTE_REMEDIATION {
			selected = append(selected, event)
		}
	}

	return selected
}

// FetchAndProcessHealthMetric is the DaemonSet loop: it writes the queued batches in order until its queue
// is shut down and empty, or ctx ends.
func (c *Connector) FetchAndProcessHealthMetric(ctx context.Context) {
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

			if err := c.writeWithRetry(batchCtx, item); err != nil {
				tracing.RecordError(span, err)
			}

			span.End()
			c.ringBuffer.HealthMetricEleProcessingCompleted(item)
		}
	}
}

// writeWithRetry writes one queued batch. After a failure, it tries the batch again in place with
// exponential backoff, up to maxRetries times. The loop holds the batch meanwhile, so the batches of a
// monitor are written in the order that it sent them. After the last retry, or when ctx ends, it drops the
// batch. It counts the new faults that found no room at the last attempt. The events of the batch that it
// wrote stay written.
func (c *Connector) writeWithRetry(ctx context.Context, item *ringbuffer.QueuedHealthEvents) error {
	delay, maxDelay := c.ringBuffer.RetryDelays()

	for retries := 0; ; retries++ {
		result, err := c.apply(ctx, item.Connection, item.Events.GetEvents(), item.StrategiesBeforeDedup)
		if err == nil {
			return nil
		}

		if retries < c.maxRetries && ctx.Err() == nil {
			slog.WarnContext(ctx, "Batch not written to NodeHealth objects, retrying it in place", "error", err,
				"retryCount", retries+1, "maxRetries", c.maxRetries, "retryDelay", delay)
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
		droppedFaults.Add(float64(result.NoRoom))

		slog.ErrorContext(ctx, dropMessage(ctx), "error", err, "retryCount", retries, "maxRetries", c.maxRetries,
			"eventCount", len(item.Events.GetEvents()))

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
