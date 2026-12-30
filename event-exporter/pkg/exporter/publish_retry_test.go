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

package exporter

import (
	"context"
	"errors"
	"testing"

	pb "github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/event-exporter/pkg/config"
	"github.com/nvidia/nvsentinel/event-exporter/pkg/transformer"
)

type stubTransformer struct{}

func (stubTransformer) Transform(context.Context, *pb.HealthEvent) (*transformer.CloudEvent, error) {
	return &transformer.CloudEvent{}, nil
}

type failingSink struct{ calls int }

func (s *failingSink) Publish(context.Context, *transformer.CloudEvent) error {
	s.calls++
	return errors.New("sink unavailable")
}

func (s *failingSink) Close(context.Context) error { return nil }

func TestPublishWithRetry_MaxBackoffDoesNotLimitAttempts(t *testing.T) {
	sink := &failingSink{}
	cfg := &config.Config{}
	cfg.Exporter.FailureHandling = config.FailureHandlingConfig{
		MaxRetries:        8,
		InitialBackoff:    "1ms",
		MaxBackoff:        "4ms",
		BackoffMultiplier: 2,
	}
	e := &HealthEventsExporter{cfg: cfg, transformer: stubTransformer{}, sink: sink}

	if err := e.publishWithRetry(context.Background(), &pb.HealthEvent{}); err == nil {
		t.Fatal("expected an error from a sink that always fails")
	}

	if want := cfg.Exporter.FailureHandling.MaxRetries + 1; sink.calls != want {
		t.Fatalf("publish attempts = %d, want %d", sink.calls, want)
	}
}
