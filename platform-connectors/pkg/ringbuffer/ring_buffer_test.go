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
	"os"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/types/known/timestamppb"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/platform-connectors/pkg/connectors"
)

var (
	clientSet  *fake.Clientset
	ctx        context.Context
	ringBuffer *RingBuffer
)

type healthEvents struct {
	healthEvent               *protos.HealthEvent
	expectedHealthEventOutput string
}

func TestMain(m *testing.M) {
	clientSet = fake.NewSimpleClientset()
	ctx = context.Background()
	exitVal := m.Run()
	os.Exit(exitVal)
}

func TestNewRingBuffer(t *testing.T) {
	ringBuffer = NewRingBuffer("ringbuffer", ctx)
	if ringBuffer == nil {
		t.Errorf("Not able to initialize ringBuffer")
	}
}

func TestRingBuffer_Queue(t *testing.T) {
	healthEventsList := []healthEvents{
		{
			healthEvent: &protos.HealthEvent{
				CheckName:          "GpuXidError",
				IsHealthy:          false,
				Message:            "",
				EntitiesImpacted:   []*protos.Entity{{EntityType: "GPU", EntityValue: "0"}},
				ErrorCode:          []string{"44"},
				IsFatal:            true,
				GeneratedTimestamp: timestamppb.New(time.Now()),
				ComponentClass:     "gpu",
			},
			expectedHealthEventOutput: "GpuXidError",
		},
		{
			healthEvent: &protos.HealthEvent{
				CheckName:          "GpuThermalWatch",
				IsHealthy:          false,
				Message:            "DCGM_FR_EC_HARDWARE_MEMORY: 0",
				EntitiesImpacted:   []*protos.Entity{{EntityType: "GPU", EntityValue: "0"}},
				ErrorCode:          []string{"ThermalWatchWarn"},
				IsFatal:            true,
				GeneratedTimestamp: timestamppb.New(time.Now()),
				ComponentClass:     "gpu",
			},
			expectedHealthEventOutput: "GpuThermalWatch",
		},
		{
			healthEvent: &protos.HealthEvent{
				CheckName:          "GpuPcieWatch",
				IsHealthy:          false,
				Message:            "DCGM_FR_PCI_REPLAY_RATE: 0",
				EntitiesImpacted:   []*protos.Entity{{EntityType: "GPU", EntityValue: "0"}},
				ErrorCode:          []string{"PcieWatchWarn"},
				IsFatal:            true,
				GeneratedTimestamp: timestamppb.New(time.Now()),
				ComponentClass:     "gpu",
			},
			expectedHealthEventOutput: "GpuPcieWatch",
		},
	}
	for _, healthEvent := range healthEventsList {
		healthEvents := &protos.HealthEvents{Version: 1, Events: make([]*protos.HealthEvent, 0)}
		healthEvents.Events = append(healthEvents.Events, healthEvent.healthEvent)
		ringBuffer.Enqueue(NewQueuedHealthEvents(healthEvents))
	}

	for testCase, healthEvent := range healthEventsList {
		item, quit := ringBuffer.Dequeue()
		if quit {
			t.Errorf("Unexpected quit signal during normal operation")
		}
		for _, healthEventItem := range item.Events.Events {
			if healthEventItem.CheckName != healthEvent.expectedHealthEventOutput {
				t.Errorf("Testcase %d. The expected healthEvent %s is not matching with the currentEvent %s from the queue", testCase, healthEvent.expectedHealthEventOutput, healthEventItem.CheckName)
			}

			queueSize := ringBuffer.healthMetricQueue.Len()
			if queueSize != len(healthEventsList)-testCase-1 {
				t.Errorf("queueSize %d is not matching with expectedQueueSize %d ", queueSize, len(healthEventsList)-testCase)
			}
			ringBuffer.HealthMetricEleProcessingCompleted(item)
		}
	}
}

func TestRingBuffer_DequeueWithCancelledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	ringBuffer := NewRingBuffer("testCancelledContext", ctx)

	cancel()

	healthEvent := &protos.HealthEvent{
		CheckName:          "GpuXidError",
		IsHealthy:          false,
		EntitiesImpacted:   []*protos.Entity{{EntityType: "GPU", EntityValue: "0"}},
		ErrorCode:          []string{"44"},
		IsFatal:            true,
		GeneratedTimestamp: timestamppb.New(time.Now()),
		ComponentClass:     "gpu",
	}
	healthEvents := &protos.HealthEvents{Version: 1, Events: []*protos.HealthEvent{healthEvent}}
	ringBuffer.Enqueue(NewQueuedHealthEvents(healthEvents))

	result, quit := ringBuffer.Dequeue()
	if !quit {
		t.Errorf("Expected quit=true when context is cancelled, got quit=false")
	}
	if result != nil {
		t.Errorf("Expected nil result when context is cancelled, got %+v", result)
	}
}

func TestRingBuffer_Discard(t *testing.T) {
	ctx := context.Background()
	ringBuffer := NewRingBuffer("testDiscard", ctx)

	healthEvent := &protos.HealthEvent{
		CheckName:          "GpuXidError",
		IsHealthy:          false,
		EntitiesImpacted:   []*protos.Entity{{EntityType: "GPU", EntityValue: "0"}},
		ErrorCode:          []string{"44"},
		IsFatal:            true,
		GeneratedTimestamp: timestamppb.New(time.Now()),
		ComponentClass:     "gpu",
	}
	healthEvents := &protos.HealthEvents{Version: 1, Events: []*protos.HealthEvent{healthEvent}}

	ringBuffer.Enqueue(NewQueuedHealthEvents(healthEvents))
	item, quit := ringBuffer.Dequeue()
	if quit {
		t.Errorf("Unexpected quit signal during normal operation")
	}

	ringBuffer.Discard(item)

	if ringBuffer.CurrentLength() != 0 {
		t.Errorf("Expected queue length 0 after Discard, got %d", ringBuffer.CurrentLength())
	}
}

func TestRingBuffer_ShutDown(t *testing.T) {
	ctx := context.Background()
	ringBuffer := NewRingBuffer("testShutdown", ctx)

	healthEvent := &protos.HealthEvent{
		CheckName:          "GpuXidError",
		IsHealthy:          false,
		EntitiesImpacted:   []*protos.Entity{{EntityType: "GPU", EntityValue: "0"}},
		ErrorCode:          []string{"44"},
		IsFatal:            true,
		GeneratedTimestamp: timestamppb.New(time.Now()),
		ComponentClass:     "gpu",
	}
	healthEvents := &protos.HealthEvents{Version: 1, Events: []*protos.HealthEvent{healthEvent}}
	ringBuffer.Enqueue(NewQueuedHealthEvents(healthEvents))

	ringBuffer.ShutDownHealthMetricQueue()

	result, quit := ringBuffer.Dequeue()
	if quit {
		t.Errorf("Expected quit=false for first item after shutdown, got quit=true")
	}
	if result == nil {
		t.Errorf("Expected to get the enqueued item, got nil")
	}
	ringBuffer.HealthMetricEleProcessingCompleted(result)

	result2, quit2 := ringBuffer.Dequeue()
	if !quit2 {
		t.Errorf("Expected quit=true on second dequeue after shutdown, got quit=false")
	}
	if result2 != nil {
		t.Errorf("Expected nil result on second dequeue after shutdown, got %+v", result2)
	}
}

func TestRingBuffer_CurrentLength(t *testing.T) {
	ctx := context.Background()
	ringBuffer := NewRingBuffer("testCurrentLength", ctx)

	if ringBuffer.CurrentLength() != 0 {
		t.Errorf("Expected initial length 0, got %d", ringBuffer.CurrentLength())
	}

	for range 3 {
		healthEvent := &protos.HealthEvent{
			CheckName:          "GpuXidError",
			IsHealthy:          false,
			EntitiesImpacted:   []*protos.Entity{{EntityType: "GPU", EntityValue: "0"}},
			ErrorCode:          []string{"44"},
			IsFatal:            true,
			GeneratedTimestamp: timestamppb.New(time.Now()),
			ComponentClass:     "gpu",
		}
		healthEvents := &protos.HealthEvents{Version: 1, Events: []*protos.HealthEvent{healthEvent}}
		ringBuffer.Enqueue(NewQueuedHealthEvents(healthEvents))
	}

	if ringBuffer.CurrentLength() != 3 {
		t.Errorf("Expected length 3 after adding 3 events, got %d", ringBuffer.CurrentLength())
	}
}

// TestRingBuffer_ProcessBatchQueuesWithTheCallerSpan: as a connector, the
// buffer accepts the batch at once and keeps the caller's span context with
// it, so the connector draining the queue joins the same trace.
func TestRingBuffer_ProcessBatchQueuesWithTheCallerSpan(t *testing.T) {
	rb := NewRingBuffer("as-connector", context.Background())

	traceID, err := trace.TraceIDFromHex("0102030405060708090a0b0c0d0e0f10")
	if err != nil {
		t.Fatal(err)
	}

	spanID, err := trace.SpanIDFromHex("0102030405060708")
	if err != nil {
		t.Fatal(err)
	}

	sc := trace.NewSpanContext(trace.SpanContextConfig{TraceID: traceID, SpanID: spanID, TraceFlags: trace.FlagsSampled})
	he := &protos.HealthEvents{Events: []*protos.HealthEvent{{NodeName: "node-a", CheckName: "check"}}}

	if err := rb.ProcessBatch(trace.ContextWithSpanContext(context.Background(), sc), he); err != nil {
		t.Fatalf("ProcessBatch returned %v", err)
	}

	queued, quit := rb.Dequeue()
	if quit {
		t.Fatal("queue signalled shutdown")
	}

	if queued.Events != he {
		t.Fatal("the queued item does not carry the batch")
	}

	if queued.ParentSpanContext.TraceID() != traceID || queued.ParentSpanContext.SpanID() != spanID {
		t.Fatalf("the queued item does not carry the caller's span context: %v", queued.ParentSpanContext)
	}

	rb.HealthMetricEleProcessingCompleted(queued)
}

func TestRingBuffer_EnqueueAfterShutdownIsNoOp(t *testing.T) {
	ringBuffer := NewRingBuffer("testEnqueueAfterShutdown", context.Background())
	ringBuffer.ShutDownHealthMetricQueue()

	ringBuffer.Enqueue(NewQueuedHealthEvents(&protos.HealthEvents{}))

	if ringBuffer.CurrentLength() != 0 {
		t.Errorf("Expected queue length 0 after shutdown, got %d", ringBuffer.CurrentLength())
	}
}

// TestRingBuffer_RetryDelays_ReturnsTheConfiguredBackoff: a connector that
// retries a batch in place backs off as the buffer was configured to.
func TestRingBuffer_RetryDelays_ReturnsTheConfiguredBackoff(t *testing.T) {
	base, maxDelay := NewRingBuffer("testDefaultDelays", context.Background()).RetryDelays()
	if base != DefaultBaseDelay || maxDelay != DefaultMaxDelay {
		t.Errorf("Expected the default backoff %v to %v, got %v to %v", DefaultBaseDelay, DefaultMaxDelay, base, maxDelay)
	}

	base, maxDelay = NewRingBuffer("testConfiguredDelays", context.Background(),
		WithRetryConfig(10*time.Millisecond, 50*time.Millisecond)).RetryDelays()
	if base != 10*time.Millisecond || maxDelay != 50*time.Millisecond {
		t.Errorf("Expected the configured backoff 10ms to 50ms, got %v to %v", base, maxDelay)
	}
}

// TestRingBuffer_CountRetry_CountsInTheRequeueSeries: an in-place retry counts
// in the same retries series as a requeue through AddRateLimited, so the
// queue's retries metric keeps moving for a connector that retries in place.
func TestRingBuffer_CountRetry_CountsInTheRequeueSeries(t *testing.T) {
	ringBuffer := NewRingBuffer("testCountRetry", context.Background(), WithRetryConfig(time.Millisecond, time.Millisecond))
	defer ringBuffer.ShutDownHealthMetricQueue()

	series := retriesCounter("testCountRetry")
	before := testutil.ToFloat64(series)

	ringBuffer.CountRetry()

	if got := testutil.ToFloat64(series) - before; got != 1 {
		t.Errorf("Expected CountRetry to add 1 to the retries series, got %v", got)
	}

	ringBuffer.Enqueue(NewQueuedHealthEvents(&protos.HealthEvents{}))

	item, quit := ringBuffer.Dequeue()
	if quit {
		t.Fatal("queue signalled shutdown")
	}

	ringBuffer.AddRateLimited(item)

	if got := testutil.ToFloat64(series) - before; got != 2 {
		t.Errorf("Expected a requeue to count in the same series, got %v after both", got)
	}
}

// TestRingBuffer_ProcessBatch_KeepsOrigin: a queued batch keeps the connection
// and the strategies before deduplication from the request context, because
// the connector writes it after the request ends.
func TestRingBuffer_ProcessBatch_KeepsOrigin(t *testing.T) {
	rb := NewRingBuffer("origin-test", context.Background())
	defer rb.ShutDownHealthMetricQueue()

	strategies := []protos.ProcessingStrategy{protos.ProcessingStrategy_EXECUTE_REMEDIATION}
	reqCtx := connectors.WithStrategiesBeforeDedup(connectors.WithConnection(context.Background(), 7), strategies)

	if err := rb.ProcessBatch(reqCtx, &protos.HealthEvents{Events: []*protos.HealthEvent{{NodeName: "n"}}}); err != nil {
		t.Fatalf("ProcessBatch: %v", err)
	}

	item, quit := rb.Dequeue()
	if quit {
		t.Fatal("queue shut down")
	}

	if item.Connection != 7 || len(item.StrategiesBeforeDedup) != 1 ||
		item.StrategiesBeforeDedup[0] != protos.ProcessingStrategy_EXECUTE_REMEDIATION {
		t.Fatalf("queued batch lost its origin: connection %d, strategies %v", item.Connection,
			item.StrategiesBeforeDedup)
	}

	rb.HealthMetricEleProcessingCompleted(item)
}
