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

package nodehealth

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	pb "github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/platform-connectors/pkg/ringbuffer"
	k8sstore "github.com/nvidia/nvsentinel/store-client/pkg/datastore/providers/kubernetes"
)

func guardedBatch(t *testing.T, node string) *pb.HealthEvents {
	t.Helper()
	target := &corev1.Node{}
	require.NoError(t, testClient.Get(t.Context(), client.ObjectKey{Name: node}, target))
	event := xid(node, "48")
	event.Metadata = map[string]string{model.MetadataTargetNodeUID: string(target.UID)}
	return &pb.HealthEvents{Events: []*pb.HealthEvent{event}}
}

func startWorker(t *testing.T, c *Connector) <-chan struct{} {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		c.FetchAndProcessHealthMetric(t.Context())
	}()
	t.Cleanup(func() {
		c.ringBuffer.ShutDownHealthMetricQueue()

		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("worker did not stop")
		}
	})
	return done
}

func TestGuardedBatch_NodeHealthQueue_AcknowledgesWrittenReportOnly(t *testing.T) {
	node := newNode(t)
	batch := guardedBatch(t, node)
	q := ringbuffer.NewRingBuffer("guarded-nodehealth", t.Context())
	c := New(k8sstore.NewWriter(testClient, 0), q, 0)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- q.ProcessBatch(ctx, batch) }()
	require.Eventually(t, func() bool { return q.CurrentLength() == 1 }, time.Second, time.Millisecond)
	select {
	case err := <-result:
		t.Fatalf("acknowledged before the worker started: %v", err)
	default:
	}

	done := startWorker(t, c)
	require.NoError(t, <-result)
	require.Equal(t, []string{"48"}, openCodes(t, node))
	batch.Events[0].IsHealthy = true
	require.NoError(t, q.ProcessBatch(ctx, batch))
	require.Empty(t, openCodes(t, node))
	q.ShutDownHealthMetricQueue()
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("queue worker did not drain")
	}
	require.Error(t, q.ProcessBatch(ctx, batch))
}

func TestGuardedBatch_CancelledCaller_DoesNotBlockQueueOrWriteLater(t *testing.T) {
	node := newNode(t)
	batch := guardedBatch(t, node)
	q := ringbuffer.NewRingBuffer("guarded-cancel", t.Context())
	c := New(k8sstore.NewWriter(testClient, 0), q, 0)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- q.ProcessBatch(ctx, batch) }()
	require.Eventually(t, func() bool { return q.CurrentLength() == 1 }, time.Second, time.Millisecond)
	cancel()
	require.ErrorIs(t, <-result, context.Canceled)

	// An ordinary report remains asynchronous even on the same connector.
	require.NoError(t, q.ProcessBatch(t.Context(), &pb.HealthEvents{Events: []*pb.HealthEvent{xid(node, "64")}}))
	q.ShutDownHealthMetricQueue()
	select {
	case <-startWorker(t, c):
	case <-time.After(5 * time.Second):
		t.Fatal("cancelled caller held the loop")
	}
	require.Equal(t, []string{"64"}, openCodes(t, node))
}

func TestGuardedBatch_StaleUID_FailsWithoutRetrying(t *testing.T) {
	const name = "guarded-stale"
	node := newNode(t)
	batch := guardedBatch(t, node)
	q := ringbuffer.NewRingBuffer(name, t.Context(), ringbuffer.WithRetryConfig(time.Hour, time.Hour))
	c := New(k8sstore.NewWriter(testClient, 0), q, 3)
	c.retryWindow = time.Minute
	startWorker(t, c)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	stale := guardedBatch(t, node)
	stale.Events[0].Metadata[model.MetadataTargetNodeUID] = "stale"
	retries := queueRetries(t, name)
	require.ErrorIs(t, q.ProcessBatch(ctx, stale), k8sstore.ErrTargetNodeUIDMismatch)
	require.Equal(t, retries, queueRetries(t, name))
	require.Equal(t, codes.Unavailable, status.Code(c.ProcessBatch(ctx, stale)))
	require.NoError(t, q.ProcessBatch(ctx, batch))
}

func TestGuardedBatch_WriteFails_ReturnsErrorAndContinues(t *testing.T) {
	node := newNode(t)
	batch := guardedBatch(t, node)
	q := ringbuffer.NewRingBuffer("guarded-failure", t.Context())
	c := New(k8sstore.NewWriter(&failingCreates{Client: testClient, failures: 2}, 0), q, 0)
	startWorker(t, c)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	require.Error(t, q.ProcessBatch(ctx, batch))
	require.NoError(t, q.ProcessBatch(ctx, batch))
	require.Equal(t, []string{"48"}, openCodes(t, node))
}

func TestGuardedBatch_ExcludedReport_DoesNotConfirmStorage(t *testing.T) {
	node := newNode(t)
	q := ringbuffer.NewRingBuffer("guarded-strategy", t.Context())
	c := New(k8sstore.NewWriter(testClient, 0), q, 0)
	startWorker(t, c)
	for _, strategy := range []pb.ProcessingStrategy{
		pb.ProcessingStrategy_STORE_ONLY, pb.ProcessingStrategy_STORE_AND_ANALYSE, pb.ProcessingStrategy_EXECUTE_REMEDIATION,
	} {
		batch := guardedBatch(t, node)
		batch.Events[0].ProcessingStrategy = strategy
		batch.Events[0].IsFatal = strategy != pb.ProcessingStrategy_EXECUTE_REMEDIATION
		require.Error(t, q.ProcessBatch(t.Context(), batch))
		require.Equal(t, codes.Unavailable, status.Code(c.ProcessBatch(t.Context(), batch)))
	}
}

func TestGuardedBatch_CancelDuringRetry_LeavesNextReportRunnable(t *testing.T) {
	const name = "guarded-inflight"
	node := newNode(t)
	q := ringbuffer.NewRingBuffer(name, t.Context(), ringbuffer.WithRetryConfig(time.Hour, time.Hour))
	c := New(k8sstore.NewWriter(&failingCreates{Client: testClient, failures: 2}, 0), q, 3)
	startWorker(t, c)

	retries := queueRetries(t, name)
	first := guardedBatch(t, node)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- q.ProcessBatch(ctx, first) }()
	require.Eventually(t, func() bool { return queueRetries(t, name) > retries }, 5*time.Second, time.Millisecond)
	cancel()
	require.Error(t, <-result)

	next := guardedBatch(t, node)
	next.Events[0].ErrorCode = []string{"79"}
	wait, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	require.NoError(t, q.ProcessBatch(wait, next))
	require.Equal(t, []string{"79"}, openCodes(t, node))
}

func TestGuardedBatch_StoppedWorker_ReleasesReceiptsAndSlots(t *testing.T) {
	node := newNode(t)
	report := guardedBatch(t, node)
	q := ringbuffer.NewRingBuffer("guarded-worker-stop", t.Context())
	c := New(k8sstore.NewWriter(testClient, 0), q, 3)
	var limits ringbuffer.Limits
	limits.Add(q, 1)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	reserved, err := limits.Reserve(ctx)
	require.NoError(t, err)

	result := make(chan error, 1)
	go func() { result <- q.ProcessBatch(reserved, report) }()
	require.Eventually(t, func() bool { return q.CurrentLength() == 1 }, time.Second, time.Millisecond)
	worker, stop := context.WithCancel(t.Context())
	stop()
	c.FetchAndProcessHealthMetric(worker)
	require.ErrorIs(t, <-result, context.Canceled)
	require.Zero(t, q.CurrentLength())

	// The stopped queue must return any slot that the caller reserved before dispatch.
	for range 2 {
		reserved, err = limits.Reserve(ctx)
		require.NoError(t, err)
		require.Error(t, q.ProcessBatch(reserved, report))
	}
}

func TestGuardedBatch_OtherQueues_KeepAsynchronousDispatch(t *testing.T) {
	report := guardedBatch(t, newNode(t))
	q := ringbuffer.NewRingBuffer("other-connector", t.Context())
	defer q.ShutDownHealthMetricQueue()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	require.NoError(t, q.ProcessBatch(ctx, report))
	item, quit := q.Dequeue()
	require.False(t, quit)
	q.HealthMetricEleProcessingCompleted(item)
}
