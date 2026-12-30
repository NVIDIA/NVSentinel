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

package dedup

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/platform-connectors/pkg/pipeline"
	"github.com/nvidia/nvsentinel/platform-connectors/pkg/ringbuffer"
	"github.com/nvidia/nvsentinel/platform-connectors/pkg/server"
)

type queuedLookup struct {
	started chan struct{}
	release chan struct{}
}

func (q queuedLookup) Name() string { return "lookup" }

func (q queuedLookup) Transform(ctx context.Context, event *pb.HealthEvent) error {
	if event.NodeName == "blocked" {
		select {
		case q.started <- struct{}{}:
		case <-q.release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
		select {
		case <-q.release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	if event.NodeName == "excluded" {
		event.ProcessingStrategy = pb.ProcessingStrategy_STORE_ONLY
	}

	return nil
}

func TestQueuedBatch_ClientCancelsAfterDedup_OnlyAcceptedBatchesChangeTracker(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	lookup := queuedLookup{started: make(chan struct{})}
	d := NewDeduplicator(newTracker(time.Minute), nil)
	store := ringbuffer.NewRingBuffer("store", ctx)
	conditions := ringbuffer.NewRingBuffer("conditions", ctx)
	t.Cleanup(store.ShutDownHealthMetricQueue)
	t.Cleanup(conditions.ShutDownHealthMetricQueue)
	s := server.PlatformConnectorServer{
		Pipeline: pipeline.New(d, lookup), Connector: conditions, BeforeDedup: store,
	}
	s.Limits.Add(store, 1)
	s.Limits.Add(conditions, 1)

	check := func(q *ringbuffer.RingBuffer, want ...pb.ProcessingStrategy) {
		t.Helper()
		require.Equal(t, 1, q.CurrentLength())
		item, quit := q.Dequeue()
		require.False(t, quit)
		defer q.HealthMetricEleProcessingCompleted(item)
		require.Len(t, item.Events.Events, len(want))
		for i, strategy := range want {
			require.Equal(t, strategy, item.Events.Events[i].ProcessingStrategy)
		}
	}
	send := func(events ...*pb.HealthEvent) {
		t.Helper()
		_, err := s.HealthEventOccurredV1(ctx, &pb.HealthEvents{Events: events})
		require.NoError(t, err)
	}
	const (
		act    = pb.ProcessingStrategy_EXECUTE_REMEDIATION
		repeat = pb.ProcessingStrategy_STORE_AND_ANALYSE
		skip   = pb.ProcessingStrategy_STORE_ONLY
	)
	send(&pb.HealthEvent{NodeName: "prior"})
	check(store, act)
	check(conditions, act)

	request, stop := context.WithCancel(ctx)
	defer stop()
	done := make(chan error, 1)
	go func() {
		_, err := s.HealthEventOccurredV1(request, &pb.HealthEvents{Events: []*pb.HealthEvent{
			{NodeName: "prior", IsHealthy: true}, {NodeName: "new"}, {NodeName: "blocked"},
		}})
		done <- err
	}()
	select {
	case <-lookup.started:
		stop()
	case <-ctx.Done():
		t.Fatal("request did not reach the lookup after deduplication")
	}
	require.Equal(t, codes.Canceled, status.Code(<-done))
	require.Zero(t, store.CurrentLength())
	require.Zero(t, conditions.CurrentLength())

	// The rejected clear and the new mark must both disappear. The first
	// resend updates the condition, and the next copy is a true repeat.
	send(&pb.HealthEvent{NodeName: "prior"}, &pb.HealthEvent{NodeName: "new"},
		&pb.HealthEvent{NodeName: "new"}, &pb.HealthEvent{NodeName: "excluded"})
	check(store, act, act, act, skip)
	check(conditions, repeat, act, repeat, skip)

	send(&pb.HealthEvent{NodeName: "new"})
	check(store, act)
	check(conditions, repeat)
	send(&pb.HealthEvent{NodeName: "new", IsHealthy: true})
	check(store, act)
	check(conditions, act)
	send(&pb.HealthEvent{NodeName: "new"})
	check(store, act)
	check(conditions, act)
}

func TestQueuedBatch_ConcurrentCommit_OnlyConflictingBatchesNeedRetry(t *testing.T) {
	for _, tc := range []struct {
		name      string
		healthy   bool
		otherCode string
		conflict  bool
	}{
		{name: "same key", otherCode: "79", conflict: true},
		{name: "different key of same check", otherCode: "31"},
		{name: "wildcard clear", healthy: true, otherCode: "31", conflict: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			lookup := queuedLookup{started: make(chan struct{}), release: make(chan struct{})}
			d := NewDeduplicator(newTracker(time.Minute), nil)
			p := pipeline.New(d, lookup)
			first := &pb.HealthEvent{NodeName: "node", IsHealthy: tc.healthy, ProcessingStrategy: pb.ProcessingStrategy_EXECUTE_REMEDIATION}
			if !tc.healthy {
				first.ErrorCode = []string{"79"}
			}
			done := make(chan error, 1)
			go func() {
				_, err := p.ProcessQueuedBatch(ctx, []*pb.HealthEvent{first, {NodeName: "blocked"}})
				done <- err
			}()
			select {
			case <-lookup.started:
			case <-ctx.Done():
				t.Fatal("request did not reach the lookup after deduplication")
			}

			act := pb.ProcessingStrategy_EXECUTE_REMEDIATION
			report := func() pb.ProcessingStrategy {
				t.Helper()
				event := &pb.HealthEvent{NodeName: "node", ErrorCode: []string{tc.otherCode}, ProcessingStrategy: act}
				_, err := p.ProcessQueuedBatch(ctx, []*pb.HealthEvent{event})
				require.NoError(t, err)
				return event.ProcessingStrategy
			}
			require.Equal(t, act, report())
			close(lookup.release)
			err := <-done
			if tc.conflict {
				require.Error(t, err)
				require.Equal(t, 1, tracked(d.tracker), "no partial commit")
			} else {
				require.NoError(t, err)
				require.Equal(t, 3, tracked(d.tracker))
			}
			require.Equal(t, pb.ProcessingStrategy_STORE_AND_ANALYSE, report())
		})
	}
}

func TestQueuedBatch_OverCapacity_OnlyLatestMarkRetained(t *testing.T) {
	d := NewDeduplicator(newTracker(time.Minute, withMaxEntries(1)), nil)
	p := pipeline.New(d, queuedLookup{})
	for _, node := range []string{"old", "new"} {
		event := &pb.HealthEvent{NodeName: node}
		_, err := p.ProcessQueuedBatch(t.Context(), []*pb.HealthEvent{event})
		require.NoError(t, err)
		require.Equal(t, 1, tracked(d.tracker))
		require.True(t, d.tracker.checkAndMark(event))
	}
}

func TestQueuedBatch_MultipleDeduplicators_ContentionCannotPartiallyCommit(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	lookup := queuedLookup{started: make(chan struct{}), release: make(chan struct{})}
	first := NewDeduplicator(newTracker(time.Minute), nil)
	second := NewDeduplicator(newTracker(time.Minute), nil)
	p := pipeline.New(first, second, lookup)

	send := func() error {
		_, err := p.ProcessQueuedBatch(ctx, []*pb.HealthEvent{{NodeName: "blocked"}})
		return err
	}
	done := make(chan error, 1)
	go func() { done <- send() }()
	select {
	case <-lookup.started:
	case <-ctx.Done():
		t.Fatal("request did not reach the lookup after deduplication")
	}

	second.tracker.mu.Lock()
	close(lookup.release)
	select {
	case err := <-done:
		second.tracker.mu.Unlock()
		require.Error(t, err)
	case <-ctx.Done():
		second.tracker.mu.Unlock()
		t.Fatal("waiting for a lock while holding another tracker")
	}
	require.Zero(t, tracked(first.tracker))
	require.Zero(t, tracked(second.tracker))
	require.NoError(t, send())
	require.Equal(t, 1, tracked(first.tracker))
	require.Equal(t, 1, tracked(second.tracker))
}
