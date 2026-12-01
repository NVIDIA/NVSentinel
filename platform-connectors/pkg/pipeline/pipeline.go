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
	"log/slog"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/nvidia/nvsentinel/commons/pkg/tracing"
	pb "github.com/nvidia/nvsentinel/data-models/pkg/protos"
)

type Transformer interface {
	Transform(ctx context.Context, event *pb.HealthEvent) error
	Name() string
}

// DeduplicatorStage is the name of the deduplication stage. This stage never drops an event. It marks a
// repeated event STORE_AND_ANALYSE, and it can also mark a new event by mistake, for example when a
// connector replica missed the clear. So the Kubernetes store connector reads the strategy of each event
// before dedup, as Process returns it.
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

// ProcessBatch runs every event of one batch through the pipeline, in order. It returns the strategy that
// Process returns for each event.
func (p *Pipeline) ProcessBatch(ctx context.Context, events []*pb.HealthEvent) []pb.ProcessingStrategy {
	beforeDedup := make([]pb.ProcessingStrategy, len(events))

	for i, event := range events {
		beforeDedup[i] = p.Process(ctx, event)
	}

	return beforeDedup
}

// Process applies the pipeline to the event. It returns the strategy before dedup, which is the processing
// strategy of the event with the changes of all stages except the deduplication stage. The chart puts the
// deduplication stage last, so the result is the strategy before that stage. A stage after it still counts.
func (p *Pipeline) Process(ctx context.Context, event *pb.HealthEvent) pb.ProcessingStrategy {
	ctx, span := tracing.StartSpan(ctx, "platform_connector.pipeline.process")
	defer span.End()

	var (
		failedCount int
		strategy    = event.GetProcessingStrategy()
	)

	for _, t := range p.transformers {
		before := event.GetProcessingStrategy()

		if err := t.Transform(ctx, event); err != nil {
			failedCount++

			slog.WarnContext(ctx, "Transformer failed",
				"transformer", t.Name(),
				"node", event.NodeName,
				"error", err)
			tracing.RecordError(span, err)
			span.AddEvent("platform_connector.pipeline.transformer_failed", trace.WithAttributes(
				attribute.String("platform_connector.pipeline.failed_transformer", t.Name()),
				attribute.String("platform_connector.pipeline.error.type", "running_transformer_failed"),
				attribute.String("platform_connector.pipeline.error.message", err.Error()),
			))
		}

		if t.Name() != DeduplicatorStage && event.GetProcessingStrategy() != before {
			strategy = event.GetProcessingStrategy()
		}
	}

	span.SetAttributes(attribute.Int("platform_connector.pipeline.failed_stage_count", failedCount))

	return strategy
}
