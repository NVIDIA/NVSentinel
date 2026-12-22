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

package server

import (
	"context"
	"errors"
	"log/slog"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/golang/protobuf/ptypes/empty"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/nvidia/nvsentinel/commons/pkg/healthpub"
	"github.com/nvidia/nvsentinel/commons/pkg/tracing"
	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	pb "github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/platform-connectors/pkg/connectors"
	"github.com/nvidia/nvsentinel/platform-connectors/pkg/pipeline"
	"github.com/nvidia/nvsentinel/platform-connectors/pkg/ringbuffer"
)

// Outcomes of one request, the label of requestDuration.
const (
	outcomeOK       = "ok"
	outcomeRejected = "rejected"
	outcomeFailed   = "failed"
)

var (
	healthEventsReceived = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "platform_connector_health_events_received_total",
		Help: "The total number of health events that the platform connector has received, " +
			"by processing strategy and event health. The labels let consumers separate " +
			"analyzer-relevant traffic (unhealthy, EXECUTE_REMEDIATION or STORE_AND_ANALYSE) " +
			"from STORE_ONLY and recovery events, e.g. for analyzer-stall alerting.",
	}, []string{"processing_strategy", "is_healthy"})

	// The strategies a stored event can carry: UNSPECIFIED is defaulted away before
	// counting, so it never appears as a label value.
	countableStrategies = []pb.ProcessingStrategy{
		pb.ProcessingStrategy_EXECUTE_REMEDIATION,
		pb.ProcessingStrategy_STORE_ONLY,
		pb.ProcessingStrategy_STORE_AND_ANALYSE,
	}

	requestDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name: "platform_connector_request_duration_seconds",
		Help: "Duration of health event batch requests, by outcome: ok, rejected (the batch is invalid) or " +
			"failed (a connector did not accept the batch; the caller retries)",
		Buckets: prometheus.DefBuckets,
	}, []string{"outcome"})
)

// strategyLabel bounds the processing_strategy label to the known enum names plus a
// single "UNKNOWN" bucket. A client on a newer proto can send a value this build does
// not know; String() would turn each distinct unknown number into its own series, so
// fold them all into one label value. The event is still stored unchanged; only the
// metric label is normalised.
func strategyLabel(s pb.ProcessingStrategy) string {
	if _, ok := pb.ProcessingStrategy_name[int32(s)]; ok {
		return s.String()
	}

	return "UNKNOWN"
}

// init exposes every countable {processing_strategy, is_healthy} series at zero so a
// quiet cluster is distinguishable from a dead exporter: a rate() over a series
// that starts at 1 cannot see its first 0->1 transition, which is the one an
// analyzer-stall alert depends on. Mirrors initMetrics() in the kubernetes connector.
// UNKNOWN is left out: it only appears on a bad input and should not read as expected.
func init() {
	for _, strategy := range countableStrategies {
		for _, isHealthy := range []string{"true", "false"} {
			healthEventsReceived.WithLabelValues(strategy.String(), isHealthy)
		}
	}
}

// PlatformConnectorServer serves the PlatformConnector gRPC service for both
// roles of the binary. A batch is validated, run through the pipeline and
// handed to the connectors, whose result is the reply. The node-local DaemonSet
// wires a set of ring buffers, so the reply follows admission and the connectors
// process ordinary batches later with their own retries. UID-bound reports
// wait for the NodeHealth worker; the deployment platform
// connector wires the connectors themselves, so the reply waits for the
// datastore write.
type PlatformConnectorServer struct {
	pb.UnimplementedPlatformConnectorServer
	pb.UnimplementedNodeHealthPublisherServer
	Pipeline  *pipeline.Pipeline
	Connector connectors.Connector
	// BeforeDedup, if set, gets its own batch: each event with the changes of
	// every pipeline stage except the deduplication stage. It is the
	// Kubernetes store connector, or its ring buffer. The reply waits for it
	// and for Connector. Without it, the pipeline copies no event.
	BeforeDedup connectors.Connector
	// Limits is empty except on a DaemonSet in Kubernetes mode.
	Limits ringbuffer.Limits
}

// ApplyEventDefaultsAndValidate fills per-event defaults in place and rejects
// batches that violate the request contract, so both roles accept exactly the
// same batches.
//
// An event without a GeneratedTimestamp is stamped with the arrival time:
// every consumer of the stored event reads the timestamp, and the health
// events analyzer cannot process an event that has none, so storing one would
// leave the analyzer stuck at that event on every restart.
func ApplyEventDefaultsAndValidate(events []*pb.HealthEvent) error {
	for _, event := range events {
		// Custom monitors that don't set processingStrategy will default to EXECUTE_REMEDIATION.
		if event.ProcessingStrategy == pb.ProcessingStrategy_UNSPECIFIED {
			event.ProcessingStrategy = pb.ProcessingStrategy_EXECUTE_REMEDIATION
		}

		if event.GeneratedTimestamp == nil {
			slog.Warn("HealthEvent has nil GeneratedTimestamp, stamping the arrival time",
				"node", event.NodeName, "agent", event.Agent, "check", event.CheckName)

			event.GeneratedTimestamp = timestamppb.Now()
		}

		if event.RecommendedAction == pb.RecommendedAction_CUSTOM && event.CustomRecommendedAction == "" {
			return status.Errorf(codes.InvalidArgument,
				"recommendedAction is CUSTOM but customRecommendedAction is empty (node=%s, agent=%s)",
				event.NodeName, event.Agent)
		}

		if err := model.ValidateEscalationActions(event); err != nil {
			return status.Errorf(codes.InvalidArgument, "%v (node=%s, agent=%s)", err, event.NodeName, event.Agent)
		}
	}

	return nil
}

// PublishNodeHealthV1 accepts only a UID-bound report. The separate RPC
// prevents a legacy server from applying a report by node name alone.
func (p *PlatformConnectorServer) PublishNodeHealthV1(ctx context.Context, he *pb.HealthEvents) (*empty.Empty, error) {
	if p.BeforeDedup == nil {
		return nil, status.Error(codes.FailedPrecondition, "NodeHealth storage is disabled")
	}

	if len(he.GetEvents()) != 1 {
		return nil, status.Error(codes.InvalidArgument, "expected one event with a target Node UID")
	}

	if _, marked := he.GetEvents()[0].GetMetadata()[model.MetadataTargetNodeUID]; !marked {
		return nil, status.Error(codes.InvalidArgument, "expected one event with a target Node UID")
	}

	return p.HealthEventOccurredV1(ctx, he)
}

// HealthEventOccurredV1 receives one batch of health events and answers once
// the connector has accepted it.
func (p *PlatformConnectorServer) HealthEventOccurredV1(ctx context.Context,
	he *pb.HealthEvents) (*empty.Empty, error) {
	start := time.Now()

	outcome, err := p.handle(ctx, he)
	requestDuration.WithLabelValues(outcome).Observe(time.Since(start).Seconds())

	if err != nil {
		return nil, err
	}

	return &empty.Empty{}, nil
}

// handle runs one batch to its reply and reports the outcome label.
func (p *PlatformConnectorServer) handle(ctx context.Context, he *pb.HealthEvents) (string, error) {
	// A caller that sent its span context in the request metadata (the
	// deployment platform connector's clients do) has every span below join
	// its trace; otherwise the trace starts here.
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		ctx = propagation.TraceContext{}.Extract(ctx, healthpub.MetadataCarrier(md))
	}

	ctx, span := tracing.StartSpan(ctx, "platform_connector.grpc.health_events_received")
	defer span.End()

	eventCount := len(he.GetEvents())
	span.SetAttributes(
		attribute.Int("platform_connector.grpc.event_count", eventCount),
	)

	slog.DebugContext(ctx, "Health events received", "events", he)

	if err := ApplyEventDefaultsAndValidate(he.GetEvents()); err != nil {
		return outcomeRejected, err
	}

	intents, err := p.nodeHealthIntents(he.GetEvents())
	if err != nil {
		return outcomeRejected, err
	}

	ctx, err = p.Limits.Reserve(ctx)
	if err != nil {
		return outcomeFailed, batchFailure(ctx, err, eventCount)
	}

	beforeDedup, err := p.transform(ctx, he)
	if err == nil && len(intents) != 0 {
		beforeDedup, err = checkNodeHealthIntents(intents, he, beforeDedup)
	}

	if err != nil {
		p.Limits.Release()

		return outcomeFailed, batchFailure(ctx, err, eventCount)
	}

	// Counted after the pipeline so processing_strategy reflects the final stored
	// value: a transformer can move an event to STORE_ONLY, and the label should name
	// what the analyzer will see. strategyLabel folds unknown values into one bucket
	// so the series stay bounded. Rejected batches are not counted; they are visible
	// via requestDuration's rejected outcome.
	for _, event := range he.GetEvents() {
		healthEventsReceived.WithLabelValues(
			strategyLabel(event.GetProcessingStrategy()),
			strconv.FormatBool(event.GetIsHealthy()),
		).Inc()
	}

	if err := p.dispatch(ctx, he, beforeDedup); err != nil {
		tracing.RecordError(span, err)

		return outcomeFailed, batchFailure(ctx, err, eventCount)
	}

	return outcomeOK, nil
}

// Keep a snapshot because the pipeline changes events in place. A UID-bound
// confirmation must reflect the requested fault or recovery on the same Node.
type nodeHealthIntent struct {
	index             int
	node, uid         string
	healthy, required bool
}

func affectsNodeHealth(event *pb.HealthEvent) bool {
	return event.GetIsHealthy() || event.GetIsFatal() || event.GetQuarantineOverrides().GetForce()
}

func (intent nodeHealthIntent) matches(event *pb.HealthEvent) bool {
	return event.GetNodeName() == intent.node && event.GetMetadata()[model.MetadataTargetNodeUID] == intent.uid &&
		event.GetIsHealthy() == intent.healthy
}

// Validate the original request before taking queue slots. A transformer can later
// exclude an eligible report, but that failure must remain retryable.
func (p *PlatformConnectorServer) nodeHealthIntents(events []*pb.HealthEvent) ([]nodeHealthIntent, error) {
	if p.BeforeDedup == nil {
		return nil, nil
	}

	var intents []nodeHealthIntent

	for i, event := range events {
		uid, guarded := event.GetMetadata()[model.MetadataTargetNodeUID]
		if !guarded {
			continue
		}

		if uid == "" || event.GetProcessingStrategy() != pb.ProcessingStrategy_EXECUTE_REMEDIATION {
			return nil, status.Error(codes.InvalidArgument, "expected a target Node UID and EXECUTE_REMEDIATION")
		}

		intents = append(intents, nodeHealthIntent{
			index: i, node: event.GetNodeName(), uid: uid,
			healthy: event.GetIsHealthy(), required: affectsNodeHealth(event),
		})
	}

	return intents, nil
}

func checkNodeHealthIntents(intents []nodeHealthIntent, outgoing, stored *pb.HealthEvents) (*pb.HealthEvents, error) {
	var filtered []*pb.HealthEvent

	start := 0

	for _, intent := range intents {
		event, write := outgoing.Events[intent.index], stored.Events[intent.index]
		if !intent.matches(event) || !intent.matches(write) ||
			write.GetProcessingStrategy() != pb.ProcessingStrategy_EXECUTE_REMEDIATION {
			return nil, errors.New("pipeline changed the target, direction or eligibility of a UID-bound report")
		}

		if affectsNodeHealth(write) {
			continue
		}

		if intent.required || affectsNodeHealth(event) {
			return nil, errors.New("pipeline excluded a requested NodeHealth write")
		}

		// A report that stayed informational has no NodeHealth write. Keep the
		// original guarded Event and let dispatch skip an empty store batch and
		// release its reservation. The two batches can alias.
		filtered = append(filtered, stored.Events[start:intent.index]...)
		start = intent.index + 1
	}

	if start == 0 {
		return stored, nil
	}

	remaining := append(filtered, stored.Events[start:]...)
	if len(remaining) == 0 {
		return nil, nil
	}

	return &pb.HealthEvents{Version: stored.Version, Events: remaining}, nil
}

// transform returns a separate batch for the NodeHealth connector when the
// pipeline has a Deduplicator. Otherwise that connector gets the same events.
func (p *PlatformConnectorServer) transform(ctx context.Context, he *pb.HealthEvents) (*pb.HealthEvents, error) {
	if p.Pipeline == nil {
		if len(p.Limits) > 0 {
			return he, ctx.Err()
		}

		return he, nil
	}

	if p.BeforeDedup == nil {
		p.Pipeline.ProcessBatch(ctx, he.GetEvents())

		return nil, nil
	}

	if len(p.Limits) > 0 {
		events, err := p.Pipeline.ProcessQueuedBatch(ctx, he.GetEvents())
		if err != nil {
			return nil, err
		}

		return &pb.HealthEvents{Version: he.GetVersion(), Events: events}, nil
	}

	return &pb.HealthEvents{
		Version: he.GetVersion(),
		Events:  p.Pipeline.ProcessBatchAndKeepBeforeDedup(ctx, he.GetEvents()),
	}, nil
}

// dispatch hands he to Connector and beforeDedup to BeforeDedup at the same
// time, and waits for both. It joins their errors, the error of BeforeDedup
// first, so that the reply carries the status that BeforeDedup chose (see
// batchFailure).
func (p *PlatformConnectorServer) dispatch(ctx context.Context, he, beforeDedup *pb.HealthEvents) error {
	if p.BeforeDedup == nil {
		return processBatch(ctx, p.Connector, he)
	}

	if beforeDedup == nil {
		p.Limits.ReleaseQueue(p.BeforeDedup)

		return processBatch(ctx, p.Connector, he)
	}

	var (
		wg             sync.WaitGroup
		beforeDedupErr error
	)

	wg.Go(func() { beforeDedupErr = p.BeforeDedup.ProcessBatch(ctx, beforeDedup) })

	err := processBatch(ctx, p.Connector, he)

	wg.Wait()

	return errors.Join(beforeDedupErr, err)
}

// processBatch hands he to c, if c is set.
func processBatch(ctx context.Context, c connectors.Connector, he *pb.HealthEvents) error {
	if c == nil {
		return nil
	}

	return c.ProcessBatch(ctx, he)
}

// batchFailure turns a connector's failure into the reply. If the caller gave
// up, the reply is the caller's own cancellation. The caller then resends the
// batch with the same key. If the connector chose a status itself, the reply is
// that status, which tells the caller whether to resend. The caller does not resend
// after InvalidArgument, for a batch that the datastore refuses as sent. It
// resends after Unavailable or ResourceExhausted from the Kubernetes store
// connector. If the connector chose no status, the reply is Unavailable, so
// that the caller retries.
func batchFailure(ctx context.Context, err error, eventCount int) error {
	if ctx.Err() != nil {
		return status.FromContextError(ctx.Err()).Err()
	}

	slog.ErrorContext(ctx, "Batch not acknowledged", "error", err, "eventCount", eventCount)

	if _, chosen := status.FromError(err); chosen {
		return err
	}

	return status.Errorf(codes.Unavailable, "batch not processed: %v", err)
}

// ConnectionTagger is the gRPC stats handler that gives each client connection an id, unique in this
// process. Every request of the connection carries the id in its context (see connectors.Connection). The
// Kubernetes store connector keeps state for each monitor connection.
type ConnectionTagger struct {
	last atomic.Uint64
}

func (t *ConnectionTagger) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context {
	return connectors.WithConnection(ctx, t.last.Add(1))
}

func (*ConnectionTagger) HandleConn(context.Context, stats.ConnStats) {}

func (*ConnectionTagger) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context {
	return ctx
}

func (*ConnectionTagger) HandleRPC(context.Context, stats.RPCStats) {}
