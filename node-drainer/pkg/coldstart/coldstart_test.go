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

package coldstart

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/node-drainer/pkg/queue"
	"github.com/nvidia/nvsentinel/store-client/pkg/client"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
)

// tombstoneRecorder is a DatabaseClient that records the documents that cold start tombstones.
type tombstoneRecorder struct {
	client.DatabaseClient
	tombstoned []any
	failOnce   string
}

func (r *tombstoneRecorder) UpdateDocument(_ context.Context, filter any, _ any) (*client.UpdateResult, error) {
	id := filter.(map[string]any)["_id"]
	if id == r.failOnce {
		r.failOnce = ""

		return nil, errors.New("database unavailable")
	}

	r.tombstoned = append(r.tombstoned, id)

	return &client.UpdateResult{}, nil
}

type drainQueue struct {
	queue.EventQueueManager
	enqueued []any
}

func (q *drainQueue) EnqueueEventGeneric(_ context.Context, _ string, _ datastore.Event, _ queue.DataStore,
	_ datastore.HealthEventStore, id any) error {
	q.enqueued = append(q.enqueued, id)

	return nil
}

type coldStartStore struct {
	datastore.HealthEventStore
	created time.Time
}

func (s *coldStartStore) FindHealthEventsByQueryBatched(_ context.Context, _ datastore.QueryBuilder,
	_ int, visit func([]datastore.HealthEventWithStatus) error) error {
	event := func(id string, created time.Time) datastore.HealthEventWithStatus {
		return datastore.HealthEventWithStatus{
			CreatedAt: created,
			RawEvent: datastore.Event{
				"_id":               id,
				"healthevent":       map[string]any{"nodeName": "node-1"},
				"healtheventstatus": map[string]any{"nodeQuarantined": string(model.Quarantined)},
			},
		}
	}

	return visit([]datastore.HealthEventWithStatus{
		event("old", s.created),
		event("other", s.created),
		event("done", s.created),
		event("current", s.created.Add(2*time.Minute)),
	})
}

func (s *coldStartStore) FindLatestHealthEventByQuery(context.Context,
	datastore.QueryBuilder) (*datastore.HealthEventWithStatus, error) {
	end := sessionEndEvent(model.UnQuarantined, s.created.Add(time.Minute))

	return &end, nil
}

func TestHandle_StaleDrainRetriesOnlyCleanup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		database := &tombstoneRecorder{failOnce: "other"}
		drains := &drainQueue{}
		start := time.Now()

		var attempts []any

		err := Handle(t.Context(), Dependencies{
			QueueManager:     drains,
			DatabaseClient:   database,
			HealthEventStore: &coldStartStore{created: time.Now()},
			DeleteCustomDrainCR: func(_ context.Context, _ model.HealthEventWithStatus, event datastore.Event) error {
				id := event["_id"]
				attempts = append(attempts, id)

				// The API recovers for one request before the other. A failed status write
				// for "other" must not repeat its successful delete.
				if (id == "old" && time.Since(start) < 3*queue.DefaultRequeueBackoffBase) ||
					(id == "other" && time.Since(start) < queue.DefaultRequeueBackoffBase) {
					assert.NotContains(t, database.tombstoned, id)

					return errors.New("API unavailable")
				}

				return nil
			},
		})
		require.NoError(t, err)
		require.Equal(t, start, time.Now(), "a failed delete must not hold up the watcher")

		// Let the API recover on the second retry, then allow time for a spurious retry.
		time.Sleep(2 * queue.MaxRequeueBackoff)
		synctest.Wait()
		assert.Equal(t, []any{"old", "old", "other", "done", "old"}, attempts)
		assert.Equal(t, []any{"done", "old", "other"}, database.tombstoned)
		assert.Equal(t, []any{"current"}, drains.enqueued)
	})
}

func TestHandle_ShutdownStopsCleanup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		database := &tombstoneRecorder{}
		deletes := 0
		start := time.Now()

		err := Handle(ctx, Dependencies{
			QueueManager:     &drainQueue{},
			DatabaseClient:   database,
			HealthEventStore: &coldStartStore{created: time.Now()},
			DeleteCustomDrainCR: func(context.Context, model.HealthEventWithStatus, datastore.Event) error {
				deletes++

				time.Sleep(10 * time.Second)

				return errors.New("API timed out")
			},
		})
		require.NoError(t, err)
		require.Equal(t, 10*time.Second, time.Since(start), "only one timeout can hold up the watcher")
		synctest.Wait()
		cancel()
		time.Sleep(queue.MaxRequeueBackoff)
		synctest.Wait()
		assert.Equal(t, 1, deletes)
		assert.Empty(t, database.tombstoned)
	})
}

func TestIsActiveQuarantineStatus(t *testing.T) {
	assert.True(t, isActiveQuarantineStatus(string(model.Quarantined)))
	assert.True(t, isActiveQuarantineStatus(string(model.AlreadyQuarantined)))
	assert.False(t, isActiveQuarantineStatus(string(model.UnQuarantined)))
	assert.False(t, isActiveQuarantineStatus(string(model.Cancelled)))
	assert.False(t, isActiveQuarantineStatus(string(model.StatusNotStarted)))
	assert.False(t, isActiveQuarantineStatus(""))
}

func TestColdStartQuery_StoppedIsNotReplayed(t *testing.T) {
	encoded, err := json.Marshal(coldStartQuery(time.Time{}).ToMongo())
	require.NoError(t, err)

	assert.NotContains(t, string(encoded), string(model.Stopped))
	assert.Contains(t, string(encoded), string(model.StatusInProgress))
}

func TestColdStartQuery_WithCutoff(t *testing.T) {
	cutoff := time.Date(2026, 7, 10, 12, 0, 0, 0, time.UTC)

	filter := coldStartQuery(cutoff).ToMongo()
	assert.Equal(t, map[string]any{"$gt": cutoff}, filter["createdAt"])
	assert.Contains(t, filter, "$or")
}
