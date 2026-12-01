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

package pipeline

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"

	pb "github.com/nvidia/nvsentinel/data-models/pkg/protos"
)

type mockTransformer struct {
	name      string
	called    bool
	processed int
	fail      bool
	mutate    func(*pb.HealthEvent)
}

func (m *mockTransformer) Transform(ctx context.Context, event *pb.HealthEvent) error {
	m.called = true
	m.processed++
	if m.fail {
		return fmt.Errorf("mock error")
	}
	if m.mutate != nil {
		m.mutate(event)
	}
	return nil
}

func (m *mockTransformer) Name() string {
	return m.name
}

func TestPipeline(t *testing.T) {
	tests := []struct {
		name         string
		transformers []Transformer
		expectCalls  int
	}{
		{
			name:         "empty-pipeline",
			transformers: []Transformer{},
			expectCalls:  0,
		},
		{
			name: "single-transformer",
			transformers: []Transformer{
				&mockTransformer{name: "t1"},
			},
			expectCalls: 1,
		},
		{
			name: "multiple-transformers",
			transformers: []Transformer{
				&mockTransformer{name: "t1"},
				&mockTransformer{name: "t2"},
				&mockTransformer{name: "t3"},
			},
			expectCalls: 3,
		},
		{
			name: "continues-on-error",
			transformers: []Transformer{
				&mockTransformer{name: "t1", fail: true},
				&mockTransformer{name: "t2"},
			},
			expectCalls: 2,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pipeline := New(tt.transformers...)
			event := &pb.HealthEvent{NodeName: "test-node"}

			pipeline.Process(context.Background(), event)

			callCount := 0
			for _, tr := range tt.transformers {
				if mock, ok := tr.(*mockTransformer); ok && mock.called {
					callCount++
				}
			}

			assert.Equal(t, tt.expectCalls, callCount)
		})
	}
}

func TestPipelineOrder(t *testing.T) {
	order := []string{}

	t1 := &mockTransformer{
		name: "first",
		mutate: func(e *pb.HealthEvent) {
			order = append(order, "first")
		},
	}

	t2 := &mockTransformer{
		name: "second",
		mutate: func(e *pb.HealthEvent) {
			order = append(order, "second")
		},
	}

	pipeline := New(t1, t2)
	event := &pb.HealthEvent{}

	pipeline.Process(context.Background(), event)

	assert.Equal(t, []string{"first", "second"}, order)
}

// TestPipeline_ProcessBatch_EveryEventPassesEveryTransformer: a batch is
// processed event by event, each through every transformer in order.
func TestPipeline_ProcessBatch_EveryEventPassesEveryTransformer(t *testing.T) {
	first := &mockTransformer{name: "first"}
	second := &mockTransformer{name: "second"}
	events := []*pb.HealthEvent{{NodeName: "n1"}, {NodeName: "n2"}, {NodeName: "n3"}}

	New(first, second).ProcessBatch(context.Background(), events)

	assert.Equal(t, 3, first.processed)
	assert.Equal(t, 3, second.processed)
}

// TestPipeline_ProcessBatch_ReturnsStrategiesBeforeDedup: ProcessBatch returns
// the strategies with the changes of all stages except the deduplication
// stage. So a repeat mark of the deduplication stage does not hide a fault
// from the Kubernetes store connector. A STORE_ONLY mark of another stage
// counts, before or after the deduplication stage. With no deduplication
// stage, it returns the strategies after the last stage.
func TestPipeline_ProcessBatch_ReturnsStrategiesBeforeDedup(t *testing.T) {
	storeOnly := &mockTransformer{name: "MetadataAugmentor", mutate: func(e *pb.HealthEvent) {
		if e.NodeName == "opted-out" {
			e.ProcessingStrategy = pb.ProcessingStrategy_STORE_ONLY
		}
	}}
	dedup := &mockTransformer{name: DeduplicatorStage, mutate: func(e *pb.HealthEvent) {
		e.ProcessingStrategy = pb.ProcessingStrategy_STORE_AND_ANALYSE
	}}

	tests := []struct {
		name   string
		stages []Transformer
		// wantStored is the strategy of each event after the pipeline, which the batch keeps.
		wantStored []pb.ProcessingStrategy
	}{
		{
			name:   "with the deduplication stage",
			stages: []Transformer{storeOnly, dedup},
			wantStored: []pb.ProcessingStrategy{
				pb.ProcessingStrategy_STORE_AND_ANALYSE, pb.ProcessingStrategy_STORE_AND_ANALYSE,
			},
		},
		{
			name:   "without the deduplication stage",
			stages: []Transformer{storeOnly},
			wantStored: []pb.ProcessingStrategy{
				pb.ProcessingStrategy_EXECUTE_REMEDIATION, pb.ProcessingStrategy_STORE_ONLY,
			},
		},
		{
			name:   "with a stage after the deduplication stage",
			stages: []Transformer{dedup, storeOnly},
			wantStored: []pb.ProcessingStrategy{
				pb.ProcessingStrategy_STORE_AND_ANALYSE, pb.ProcessingStrategy_STORE_ONLY,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			batch := []*pb.HealthEvent{
				{NodeName: "repeat", ProcessingStrategy: pb.ProcessingStrategy_EXECUTE_REMEDIATION},
				{NodeName: "opted-out", ProcessingStrategy: pb.ProcessingStrategy_EXECUTE_REMEDIATION},
			}

			before := New(tt.stages...).ProcessBatch(context.Background(), batch)

			assert.Equal(t, []pb.ProcessingStrategy{
				pb.ProcessingStrategy_EXECUTE_REMEDIATION, pb.ProcessingStrategy_STORE_ONLY,
			}, before)
			assert.Equal(t, tt.wantStored, []pb.ProcessingStrategy{
				batch[0].ProcessingStrategy, batch[1].ProcessingStrategy,
			}, "the batch keeps the strategies after the pipeline")
		})
	}
}
