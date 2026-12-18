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

// Package pipeline provides a transformer pipeline for processing health events.
// It includes a registry-based factory for creating transformers from configuration.
package pipeline

import (
	"context"
	"errors"
	"log/slog"
	"slices"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"

	"github.com/nvidia/nvsentinel/commons/pkg/tracing"
	pb "github.com/nvidia/nvsentinel/data-models/pkg/protos"
)

type Transformer interface {
	Transform(ctx context.Context, event *pb.HealthEvent) error
	Name() string
}

// DeduplicatorStage is the name of the deduplication stage. This stage never drops an event. It marks a
// repeated event STORE_AND_ANALYSE, and it can also mark a new event by mistake, for example when a
// connector replica missed the clear. So the Kubernetes store connector gets each event as it is before
// this stage (see ProcessBatchAndKeepBeforeDedup).
const DeduplicatorStage = "Deduplicator"

// Pipeline runs configured transformers for each event.
type Pipeline struct {
	transformers []Transformer
}

func New(transformers ...Transformer) *Pipeline {
	return &Pipeline{transformers: transformers}
}

// Close releases resources owned by transformers that expose a Close method.
func (p *Pipeline) Close() {
	for _, t := range p.transformers {
		closer, ok := t.(interface{ Close() error })
		if !ok {
			continue
		}

		if err := closer.Close(); err != nil {
			slog.Warn("Failed to close pipeline transformer", "transformer", t.Name(), "error", err)
		}
	}
}

// ProcessBatch runs every event of one batch through the pipeline, in order.
func (p *Pipeline) ProcessBatch(ctx context.Context, events []*pb.HealthEvent) {
	for _, event := range events {
		p.Process(ctx, event)
	}
}

// ProcessBatchAndKeepBeforeDedup runs the batch as ProcessBatch does. It also returns each event with the
// changes of every stage except the deduplication stage, in the order of the batch. If the pipeline has a
// deduplication stage, these events are copies. Otherwise they are the events of the batch.
func (p *Pipeline) ProcessBatchAndKeepBeforeDedup(ctx context.Context, events []*pb.HealthEvent) []*pb.HealthEvent {
	beforeDedup := make([]*pb.HealthEvent, len(events))

	for i, event := range events {
		beforeDedup[i] = p.process(ctx, event, true, false)
	}

	return beforeDedup
}

// QueuedDedup keeps marks and clears private while the caller can still
// cancel a socket batch. Each batch visits its stages sequentially.
type QueuedDedup interface {
	LockUnchanged(wait bool) bool
	Commit()
	Unlock()
}

type queuedDedupKey struct{}
type dedupBatch map[Transformer]QueuedDedup

// PendingDedup returns a stage's private tracker only for a socket pipeline
// with further stages after the first Deduplicator.
func PendingDedup(ctx context.Context, stage Transformer, begin func() QueuedDedup) QueuedDedup {
	batch, ok := ctx.Value(queuedDedupKey{}).(dedupBatch)
	if !ok {
		return nil
	}

	if batch[stage] == nil {
		batch[stage] = begin()
	}

	return batch[stage]
}

// Hold each tracker from validation through commit, never across a lookup.
// With multiple trackers, do not wait for locks in an arbitrary order.
func commitDedup(ctx context.Context, pending dedupBatch) error {
	for _, d := range pending {
		if !d.LockUnchanged(len(pending) == 1) {
			return errors.New("concurrent batch conflicts with deduplication state")
		}

		defer d.Unlock()
	}

	if err := ctx.Err(); err != nil {
		return err
	}

	for _, d := range pending {
		d.Commit()
	}

	return nil
}

// ProcessQueuedBatch prepares the whole batch before a final Deduplicator changes
// its tracker. After that point both reserved queues must receive every event.
// A custom pipeline with an earlier Deduplicator keeps its configured order.
func (p *Pipeline) ProcessQueuedBatch(ctx context.Context, events []*pb.HealthEvent) ([]*pb.HealthEvent, error) {
	prepare := p

	var (
		final   *Pipeline
		pending dedupBatch
	)

	first := slices.IndexFunc(p.transformers, func(t Transformer) bool { return t.Name() == DeduplicatorStage })
	if first >= 0 && first == len(p.transformers)-1 {
		prepare = New(p.transformers[:first]...)
		final = New(p.transformers[first])
	} else if first >= 0 {
		pending = make(dedupBatch)
		ctx = context.WithValue(ctx, queuedDedupKey{}, pending)
	}

	beforeDedup := make([]*pb.HealthEvent, len(events))
	for i, event := range events {
		beforeDedup[i] = prepare.process(ctx, event, true, true)
		if err := ctx.Err(); err != nil {
			// A cancelled metadata lookup can leave an event without its managed-label gate.
			return nil, err
		}
	}

	if final != nil {
		for i, event := range events {
			beforeDedup[i] = final.process(ctx, event, true, false)
		}
	}

	if len(pending) > 0 {
		if err := commitDedup(ctx, pending); err != nil {
			return nil, err
		}
	}

	return beforeDedup, nil
}

// Process applies the pipeline to the event.
func (p *Pipeline) Process(ctx context.Context, event *pb.HealthEvent) {
	p.process(ctx, event, false, false)
}

// process applies the pipeline to event. If keep is true, it copies event right before the deduplication
// stage. That stage changes only event, and each later stage changes event and the copy. process returns the
// copy, or event when it made no copy.
//
// Known limit: with a copy, each stage after the deduplication stage runs twice for the event, so its metrics
// count the event twice. The chart puts the deduplication stage last.
func (p *Pipeline) process(ctx context.Context, event *pb.HealthEvent, keep, stopOnCancel bool) *pb.HealthEvent {
	ctx, span := tracing.StartSpan(ctx, "platform_connector.pipeline.process")
	defer span.End()

	var failedCount int

	run := func(t Transformer, e *pb.HealthEvent) {
		if err := t.Transform(ctx, e); err != nil {
			failedCount++

			slog.WarnContext(ctx, "Transformer failed",
				"transformer", t.Name(),
				"node", e.NodeName,
				"error", err)
			tracing.RecordError(span, err)
			span.AddEvent("platform_connector.pipeline.transformer_failed", trace.WithAttributes(
				attribute.String("platform_connector.pipeline.failed_transformer", t.Name()),
				attribute.String("platform_connector.pipeline.error.type", "running_transformer_failed"),
				attribute.String("platform_connector.pipeline.error.message", err.Error()),
			))
		}
	}

	kept := event

	for _, t := range p.transformers {
		if stopOnCancel && ctx.Err() != nil {
			break
		}

		if keep && kept == event && t.Name() == DeduplicatorStage {
			kept = proto.Clone(event).(*pb.HealthEvent)
		}

		run(t, event)

		if kept != event && t.Name() != DeduplicatorStage {
			run(t, kept)
		}
	}

	span.SetAttributes(attribute.Int("platform_connector.pipeline.failed_stage_count", failedCount))

	return kept
}
