// Copyright (c) 2026, NVIDIA CORPORATION.  All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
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
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	pb "github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/platform-connectors/pkg/pipeline"
	"github.com/nvidia/nvsentinel/platform-connectors/pkg/ringbuffer"
	"github.com/nvidia/nvsentinel/platform-connectors/pkg/transformers/overrides"
)

func TestPublishNodeHealthV1_InvalidRequest_DoesNotDispatch(t *testing.T) {
	marked := &pb.HealthEvent{NodeName: "node-b", Metadata: map[string]string{model.MetadataTargetNodeUID: "uid-b"}}
	for _, tc := range []struct {
		name     string
		events   []*pb.HealthEvent
		disabled bool
		want     codes.Code
	}{
		{name: "storage disabled", events: []*pb.HealthEvent{marked}, disabled: true, want: codes.FailedPrecondition},
		{name: "empty", want: codes.InvalidArgument},
		{name: "unmarked", events: []*pb.HealthEvent{{NodeName: "node-b"}}, want: codes.InvalidArgument},
		{name: "empty UID", events: []*pb.HealthEvent{{
			NodeName: "node-b", Metadata: map[string]string{model.MetadataTargetNodeUID: ""},
		}}, want: codes.InvalidArgument},
		{name: "multiple", events: []*pb.HealthEvent{marked, marked}, want: codes.InvalidArgument},
		{name: "invalid marked event", events: []*pb.HealthEvent{{
			NodeName: "node-b", Metadata: marked.Metadata, RecommendedAction: pb.RecommendedAction_CUSTOM,
		}}, want: codes.InvalidArgument},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, conditions := &fakeConnector{}, &fakeConnector{}
			srv := newServer(conditions, nil)
			if !tc.disabled {
				srv.BeforeDedup = store
			}
			reply, err := srv.PublishNodeHealthV1(t.Context(), &pb.HealthEvents{Events: tc.events})
			require.Equal(t, tc.want, status.Code(err))
			require.Nil(t, reply)
			require.Zero(t, store.calls.Load())
			require.Zero(t, conditions.calls.Load())
		})
	}
}

func TestPublishNodeHealthV1_MarkedReport_ReflectsStoreResult(t *testing.T) {
	for _, tc := range []struct {
		name     string
		queueErr error
		want     codes.Code
	}{
		{name: "accepted", want: codes.OK},
		{name: "queue failed", queueErr: errors.New("queue write failed"), want: codes.Unavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := &fakeConnector{err: tc.queueErr}
			srv := newServer(nil, nil)
			srv.BeforeDedup = store
			batch := keyedBatch("move", "node-b")
			batch.Events[0].IsFatal = true
			batch.Events[0].Metadata[model.MetadataTargetNodeUID] = "uid-b"

			reply, err := srv.PublishNodeHealthV1(t.Context(), batch)
			require.Equal(t, tc.want, status.Code(err))
			require.Equal(t, int32(1), store.calls.Load())
			if tc.queueErr != nil {
				require.Nil(t, reply)
				require.Empty(t, store.accepted)
				return
			}
			require.NotNil(t, reply)
			require.Len(t, store.accepted, 1)
			event := store.accepted[0].Events[0]
			require.Equal(t, "uid-b", event.Metadata[model.MetadataTargetNodeUID])
			require.Equal(t, pb.ProcessingStrategy_EXECUTE_REMEDIATION, event.ProcessingStrategy)
		})
	}
}

func handoffOverride(t *testing.T, change overrides.Override) pipeline.Transformer {
	t.Helper()

	stage, err := overrides.NewProcessor(&overrides.Config{
		Enabled: true,
		Rules:   []overrides.Rule{{Name: "handoff", When: "true", Override: change}},
	})
	require.NoError(t, err)

	return stage
}

func TestPublishNodeHealthV1_OverrideCannotReverseOrDiscardHandoff(t *testing.T) {
	on, off := true, false
	for _, tc := range []struct {
		name    string
		healthy bool
		stage   pipeline.Transformer
	}{
		{"fault to clear", false, handoffOverride(t, overrides.Override{IsHealthy: &on})},
		{"clear to fault", true, handoffOverride(t, overrides.Override{IsHealthy: &off})},
		{"fatal to informational", false, handoffOverride(t, overrides.Override{IsFatal: &off})},
		{"excluded", false, &storeOnlyTransformer{checkName: "check"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, conditions := &fakeConnector{}, &fakeConnector{}
			s := newServer(conditions, pipeline.New(tc.stage, markRepeat{}))
			s.BeforeDedup = store

			batch := keyedBatch("move", "node-b")
			event := batch.Events[0]
			event.Metadata[model.MetadataTargetNodeUID] = "uid-b"
			event.IsFatal, event.IsHealthy = true, tc.healthy
			_, err := s.PublishNodeHealthV1(t.Context(), batch)
			require.Equal(t, codes.Unavailable, status.Code(err))
			require.Zero(t, store.calls.Load())
			require.Zero(t, conditions.calls.Load())
		})
	}
}

func TestPublishNodeHealthV1_InformationalReport_PreservesEventTarget(t *testing.T) {
	store, conditions := &fakeConnector{}, &fakeConnector{}
	s := &PlatformConnectorServer{BeforeDedup: store, Connector: conditions}
	batch := keyedBatch("move", "node-b")
	batch.Events[0].Metadata[model.MetadataTargetNodeUID] = "uid-b"
	_, err := s.PublishNodeHealthV1(t.Context(), batch)
	require.NoError(t, err)
	require.Zero(t, store.calls.Load())
	require.Empty(t, store.accepted)
	require.Len(t, conditions.accepted, 1)
	require.Equal(t, "uid-b", conditions.accepted[0].Events[0].Metadata[model.MetadataTargetNodeUID])
}

func TestPublishNodeHealthV1_PromotedToFatal_WaitsForGuardedWrite(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	store := ringbuffer.NewRingBuffer("handoff-promoted", ctx)
	store.EnableTargetUIDCompletion()
	t.Cleanup(store.ShutDownHealthMetricQueue)
	on := true
	s := newServer(&fakeConnector{}, pipeline.New(handoffOverride(t, overrides.Override{IsFatal: &on}), markRepeat{}))
	s.BeforeDedup = store
	s.Limits.Add(store, 1)

	batch := keyedBatch("move", "node-b")
	batch.Events[0].Metadata[model.MetadataTargetNodeUID] = "uid-b"
	result := make(chan error, 1)
	go func() {
		_, err := s.PublishNodeHealthV1(ctx, batch)
		result <- err
	}()

	require.Eventually(t, func() bool { return store.CurrentLength() == 1 }, time.Second, time.Millisecond)
	item, quit := store.Dequeue()
	require.False(t, quit)
	require.Len(t, item.Events.Events, 1)
	event := item.Events.Events[0]
	require.True(t, event.IsFatal)
	require.False(t, event.IsHealthy)
	require.Equal(t, "uid-b", event.Metadata[model.MetadataTargetNodeUID])
	require.Equal(t, pb.ProcessingStrategy_EXECUTE_REMEDIATION, event.ProcessingStrategy)
	select {
	case err := <-result:
		t.Fatalf("returned before the write completed: %v", err)
	default:
	}

	store.Complete(item, errors.New("failed to store promoted report"))
	require.Equal(t, codes.Unavailable, status.Code(<-result))
}

func TestHealthEventOccurredV1_MixedReports_SkipsOnlyInformationalNodeHealthWrites(t *testing.T) {
	store, conditions := &fakeConnector{}, &fakeConnector{}
	s := &PlatformConnectorServer{BeforeDedup: store, Connector: conditions}
	batch := keyedBatch("mixed", "first", "notice", "clear", "second-notice", "last")
	for _, e := range batch.Events[1:4] {
		e.Metadata[model.MetadataTargetNodeUID] = e.NodeName + "-uid"
	}
	batch.Events[2].IsHealthy = true

	_, err := s.HealthEventOccurredV1(t.Context(), batch)
	require.NoError(t, err)
	require.Len(t, store.accepted, 1)
	require.Len(t, conditions.accepted, 1)
	require.Len(t, conditions.accepted[0].Events, 5)
	got := store.accepted[0].Events
	require.Len(t, got, 3)
	require.Equal(t, []string{"first", "clear", "last"}, []string{got[0].NodeName, got[1].NodeName, got[2].NodeName})
	require.Equal(t, "clear-uid", got[1].Metadata[model.MetadataTargetNodeUID])
}

func TestPublishNodeHealthV1_ExcludedReport_ReleasesReservations(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	store := ringbuffer.NewRingBuffer("handoff-storage", ctx)
	conditions := ringbuffer.NewRingBuffer("handoff-conditions", ctx)
	t.Cleanup(store.ShutDownHealthMetricQueue)
	t.Cleanup(conditions.ShutDownHealthMetricQueue)
	s := newServer(conditions, pipeline.New(&storeOnlyTransformer{checkName: "check"}))
	s.BeforeDedup = store
	s.Limits.Add(store, 1)
	s.Limits.Add(conditions, 1)

	batch := keyedBatch("move", "node-b")
	batch.Events[0].Metadata[model.MetadataTargetNodeUID] = "uid-b"
	batch.Events[0].IsFatal = true
	_, err := s.PublishNodeHealthV1(ctx, batch)
	require.Equal(t, codes.Unavailable, status.Code(err))
	require.Zero(t, store.CurrentLength())
	require.Zero(t, conditions.CurrentLength())
	_, err = s.Limits.Reserve(ctx)
	require.NoError(t, err)
	s.Limits.Release()
}

func TestHealthEventOccurredV1_InvalidGuard_RejectsBeforeReservation(t *testing.T) {
	for _, tc := range []struct {
		name     string
		uid      string
		strategy pb.ProcessingStrategy
	}{
		{"empty UID", "", pb.ProcessingStrategy_EXECUTE_REMEDIATION},
		{"store only", "uid-a", pb.ProcessingStrategy_STORE_ONLY},
		{"analyse", "uid-a", pb.ProcessingStrategy_STORE_AND_ANALYSE},
		{"unknown strategy", "uid-a", pb.ProcessingStrategy(99)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, conditions := &fakeConnector{}, &fakeConnector{}
			s := newServer(conditions, nil)
			s.BeforeDedup = store
			queue := ringbuffer.NewRingBuffer("invalid-guard", t.Context())
			t.Cleanup(queue.ShutDownHealthMetricQueue)
			s.Limits.Add(queue, 1)
			_, err := s.Limits.Reserve(t.Context())
			require.NoError(t, err)
			defer s.Limits.Release()

			// A full queue and a cancelled caller make any attempted reservation fail.
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			batch := keyedBatch("bad", "ordinary", "marked")
			marked := batch.Events[1]
			marked.Metadata[model.MetadataTargetNodeUID] = tc.uid
			marked.ProcessingStrategy = tc.strategy
			outcome, err := s.handle(ctx, batch)
			require.Equal(t, outcomeRejected, outcome)
			require.Equal(t, codes.InvalidArgument, status.Code(err))
			reply, err := s.HealthEventOccurredV1(ctx, batch)
			require.Nil(t, reply)
			require.Equal(t, codes.InvalidArgument, status.Code(err))
			reply, err = s.PublishNodeHealthV1(ctx, &pb.HealthEvents{Events: []*pb.HealthEvent{marked}})
			require.Nil(t, reply)
			require.Equal(t, codes.InvalidArgument, status.Code(err))
			require.Zero(t, store.calls.Load())
			require.Zero(t, conditions.calls.Load())
		})
	}
}

func TestHealthEventOccurredV1_DatabaseMode_DoesNotInterpretTargetUID(t *testing.T) {
	store := &fakeConnector{}
	s := newServer(store, nil)
	batch := keyedBatch("database", "node-a")
	batch.Events[0].Metadata[model.MetadataTargetNodeUID] = ""
	batch.Events[0].ProcessingStrategy = pb.ProcessingStrategy_STORE_ONLY
	_, err := s.HealthEventOccurredV1(t.Context(), batch)
	require.NoError(t, err)
	require.Len(t, store.accepted, 1)
	require.Equal(t, pb.ProcessingStrategy_STORE_ONLY, store.accepted[0].GetEvents()[0].GetProcessingStrategy())
}

func TestPublishNodeHealthV1_EmptyBatches_DoNotBlockNotices(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	q := ringbuffer.NewRingBuffer("notice-test", ctx)
	q.EnableTargetUIDCompletion()
	t.Cleanup(q.ShutDownHealthMetricQueue)
	s := &PlatformConnectorServer{BeforeDedup: q}
	s.Limits.Add(q, 5)

	send := func(ctx context.Context, key string, fatal bool) error {
		b := keyedBatch(key, "node-b")
		b.Events[0].Metadata[model.MetadataTargetNodeUID] = "uid-b"
		b.Events[0].IsFatal = fatal
		_, err := s.PublishNodeHealthV1(ctx, b)

		return err
	}

	done := make(chan error, 1)
	go func() { done <- send(ctx, "fatal", true) }()

	require.Eventually(t, func() bool { return q.CurrentLength() == 1 }, time.Second, time.Millisecond)
	active, quit := q.Dequeue()
	require.False(t, quit)

	for _, key := range []string{"a", "b", "c", "d"} {
		require.NoError(t, send(ctx, key, false))
	}

	short, stop := context.WithTimeout(ctx, 100*time.Millisecond)
	defer stop()

	err := send(short, "e", false)
	t.Logf("queued=%d, fifth notice=%s", q.CurrentLength(), status.Code(err))

	q.Complete(active, nil)
	require.NoError(t, <-done)

	for q.CurrentLength() > 0 {
		item, quit := q.Dequeue()
		require.False(t, quit)
		require.Empty(t, item.Events.Events)
		q.Complete(item, nil)
	}

	require.NoError(t, err)
}

func TestPublishNodeHealthV1_EmptyBatch_ReleasesOnlyStoreSlot(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	store := ringbuffer.NewRingBuffer("empty-store", ctx)
	store.EnableTargetUIDCompletion()
	conditions := ringbuffer.NewRingBuffer("empty-conditions", ctx)
	t.Cleanup(store.ShutDownHealthMetricQueue)
	t.Cleanup(conditions.ShutDownHealthMetricQueue)

	s := &PlatformConnectorServer{BeforeDedup: store, Connector: conditions}
	s.Limits.Add(store, 1)
	s.Limits.Add(conditions, 1)

	notice := keyedBatch("notice", "node-b")
	notice.Events[0].Metadata[model.MetadataTargetNodeUID] = "uid-b"
	_, err := s.PublishNodeHealthV1(ctx, notice)
	require.NoError(t, err)
	require.Zero(t, store.CurrentLength())
	require.Equal(t, 1, conditions.CurrentLength())

	// Store slot was released, but conditions slot is still held until drained.
	short, stop := context.WithTimeout(ctx, 50*time.Millisecond)
	defer stop()
	_, err = s.Limits.Reserve(short)
	require.ErrorIs(t, err, context.DeadlineExceeded)

	condItem, quit := conditions.Dequeue()
	require.False(t, quit)
	require.Len(t, condItem.Events.Events, 1)
	require.Equal(t, "uid-b", condItem.Events.Events[0].Metadata[model.MetadataTargetNodeUID])
	conditions.Complete(condItem, nil)

	// A healthy clear still enqueues to store and waits for write confirmation.
	clearBatch := keyedBatch("clear", "node-b")
	clearBatch.Events[0].Metadata[model.MetadataTargetNodeUID] = "uid-b"
	clearBatch.Events[0].IsHealthy = true
	clearDone := make(chan error, 1)
	go func() {
		_, callErr := s.PublishNodeHealthV1(ctx, clearBatch)
		clearDone <- callErr
	}()

	require.Eventually(t, func() bool { return store.CurrentLength() == 1 }, time.Second, time.Millisecond)
	storeItem, quit := store.Dequeue()
	require.False(t, quit)
	require.Len(t, storeItem.Events.Events, 1)
	require.True(t, storeItem.Events.Events[0].IsHealthy)
	store.Complete(storeItem, nil)

	condItem, quit = conditions.Dequeue()
	require.False(t, quit)
	conditions.Complete(condItem, nil)

	require.NoError(t, <-clearDone)
}
