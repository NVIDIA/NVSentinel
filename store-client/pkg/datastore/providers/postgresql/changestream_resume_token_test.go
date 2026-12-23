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

package postgresql

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/google/uuid"
	"github.com/lib/pq"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nvidia/nvsentinel/store-client/pkg/client"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
)

// TestResumeTokenAdvancedOnSend verifies that lastEventID IS updated
// when an event is sent to the channel. This ensures that MarkProcessed()
// with empty token correctly uses the position of the last SENT event.
// When an event is sent but not yet processed, it can be redelivered on restart
// because it hasn't been marked as processed in the database yet.
func TestResumeTokenAdvancedOnSend(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()

	ctx := context.Background()
	clientName := "test-client"
	tableName := "test_table"

	// Mock loadResumePosition - start from event ID 0
	mock.ExpectQuery("SELECT resume_token FROM resume_tokens").
		WithArgs(clientName).
		WillReturnRows(sqlmock.NewRows([]string{"resume_token"}).
			AddRow(`{"eventID": 0, "timestamp": "2025-01-01T00:00:00Z"}`))

	watcher := &PostgreSQLChangeStreamWatcher{
		db:          db,
		clientName:  clientName,
		tableName:   tableName,
		events:      make(chan datastore.EventWithToken, 10),
		stopCh:      make(chan struct{}),
		lastEventID: 0,
	}

	err = watcher.loadResumePosition(ctx)
	require.NoError(t, err)
	assert.Equal(t, int64(0), watcher.lastEventID, "Should start at event ID 0")

	// Simulate processing an event
	recordID := uuid.New()
	newValues := map[string]any{
		"id":   recordID.String(),
		"name": "test",
	}

	events := []datastore.EventWithToken{
		{
			Event: map[string]any{
				"_id": map[string]any{
					"_data": "1",
				},
				"operationType": "insert",
				"fullDocument":  newValues,
			},
			ResumeToken: []byte("1"),
		},
	}

	// Send event to channel
	err = watcher.sendEventsToChannel(ctx, events)
	require.NoError(t, err)

	// Verify lastEventID WAS updated after sending
	assert.Equal(t, int64(1), watcher.lastEventID,
		"lastEventID SHOULD be updated in sendEventsToChannel to track last sent event")

	// Receive the event from channel
	select {
	case event := <-watcher.events:
		assert.Equal(t, []byte("1"), event.ResumeToken)

		// Now simulate the application calling MarkProcessed
		mock.ExpectExec("UPDATE datastore_changelog SET processed").
			WithArgs(int64(1), tableName).
			WillReturnResult(sqlmock.NewResult(0, 1))

		mock.ExpectExec("INSERT INTO resume_tokens").
			WillReturnResult(sqlmock.NewResult(0, 1))

		err = watcher.MarkProcessed(ctx, event.ResumeToken)
		require.NoError(t, err)

		// lastEventID remains at 1 (was already set in sendEventsToChannel)
		assert.Equal(t, int64(1), watcher.lastEventID,
			"lastEventID should remain 1 after MarkProcessed")

	case <-time.After(1 * time.Second):
		t.Fatal("Timeout waiting for event")
	}

	assert.NoError(t, mock.ExpectationsWereMet())
}

// TestResumeTokenAdvancedEvenForFilteredEvents verifies THE CRITICAL FIX:
// lastEventID MUST advance even when events are filtered by the pipeline.
// This prevents the deadlock bug where filtered events would be re-fetched infinitely.
//
// BEFORE FIX: lastEventID stayed at 0, causing infinite re-fetch of event 1
// AFTER FIX: lastEventID advances to 1, next poll skips event 1
func TestResumeTokenAdvancedEvenForFilteredEvents(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()

	ctx := context.Background()
	clientName := "test-client"
	tableName := "test_table"

	// Mock loadResumePosition
	mock.ExpectQuery("SELECT resume_token FROM resume_tokens").
		WithArgs(clientName).
		WillReturnRows(sqlmock.NewRows([]string{"resume_token"}).
			AddRow(`{"eventID": 0, "timestamp": "2025-01-01T00:00:00Z"}`))

	// Create a pipeline filter that rejects all events
	pipelineFilter, err := NewPipelineFilter([]any{
		map[string]any{
			"$match": map[string]any{
				"operationType": "update", // Only accept updates
			},
		},
	})
	require.NoError(t, err)

	watcher := &PostgreSQLChangeStreamWatcher{
		db:             db,
		clientName:     clientName,
		tableName:      tableName,
		events:         make(chan datastore.EventWithToken, 10),
		stopCh:         make(chan struct{}),
		lastEventID:    0,
		pipelineFilter: pipelineFilter,
	}

	err = watcher.loadResumePosition(ctx)
	require.NoError(t, err)

	// Create an INSERT event (which will be filtered out)
	recordID := uuid.New()
	newValues := map[string]any{
		"id":   recordID.String(),
		"name": "test",
	}

	events := []datastore.EventWithToken{
		{
			Event: map[string]any{
				"_id": map[string]any{
					"_data": "1",
				},
				"operationType": "insert", // Will be filtered (we only accept "update")
				"fullDocument":  newValues,
			},
			ResumeToken: []byte("1"),
		},
	}

	// Send events through pipeline filter
	err = watcher.sendEventsToChannel(ctx, events)
	require.NoError(t, err)

	// Verify event was filtered and NOT sent to channel
	select {
	case <-watcher.events:
		t.Fatal("Event should have been filtered out")
	case <-time.After(100 * time.Millisecond):
		// Expected - event was filtered
	}

	// 🔥 THE CRITICAL FIX VERIFICATION 🔥
	// lastEventID MUST advance to 1 even though the event was filtered.
	// This ensures next poll fetches WHERE id > 1, skipping the filtered event.
	assert.Equal(t, int64(1), watcher.lastEventID,
		"lastEventID MUST advance for filtered events to prevent infinite re-fetch")

	assert.NoError(t, mock.ExpectationsWereMet())
}

// TestResumeAfterRestartSkipsProcessedEvents verifies that when a watcher
// restarts with lastEventID=N, it correctly resumes from WHERE id > N,
// skipping event N (which was already processed before the restart).
func TestResumeAfterRestartSkipsProcessedEvents(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()

	ctx := context.Background()
	clientName := "test-client"
	tableName := "test_table"

	// Simulate restart: loadResumePosition returns eventID=5
	// (meaning events 1-5 were processed before restart)
	mock.ExpectQuery("SELECT resume_token FROM resume_tokens").
		WithArgs(clientName).
		WillReturnRows(sqlmock.NewRows([]string{"resume_token"}).
			AddRow(`{"eventID": 5, "timestamp": "2025-01-01T00:00:00Z"}`))

	watcher := &PostgreSQLChangeStreamWatcher{
		db:         db,
		clientName: clientName,
		tableName:  tableName,
		events:     make(chan datastore.EventWithToken, 10),
		stopCh:     make(chan struct{}),
	}

	err = watcher.loadResumePosition(ctx)
	require.NoError(t, err)
	assert.Equal(t, int64(5), watcher.lastEventID, "Should load last processed event ID")

	// Mock fetchNewChanges query: should fetch WHERE (changed_at, id) > ($2, $3)
	// Now uses timestamp-based resume (3 args: tableName, timestamp, eventID)
	recordID := uuid.New()
	mock.ExpectQuery("SELECT id, record_id, operation, old_values, new_values, changed_at").
		WithArgs(tableName, sqlmock.AnyArg(), int64(5)). // timestamp-based resume
		WillReturnRows(sqlmock.NewRows(
			[]string{"id", "record_id", "operation", "old_values", "new_values", "changed_at"}).
			AddRow(6, recordID, "INSERT", nil, []byte(`{"id": "test"}`), time.Now()).
			AddRow(7, recordID, "INSERT", nil, []byte(`{"id": "test2"}`), time.Now()))

	err = watcher.fetchNewChanges(ctx)
	require.NoError(t, err)

	// Verify we received events 6 and 7 (not 5)
	event1 := <-watcher.events
	assert.Equal(t, []byte("6"), event1.ResumeToken)

	event2 := <-watcher.events
	assert.Equal(t, []byte("7"), event2.ResumeToken)

	assert.NoError(t, mock.ExpectationsWereMet())
}

// TestConcurrentClientsWithDifferentFilters verifies that two clients
// with different pipeline filters can process the same events independently
// without interfering with each other's resume tokens.
func TestConcurrentClientsWithDifferentFilters(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()

	ctx := context.Background()
	tableName := "test_table"

	// Client 1: only accepts INSERT operations
	client1Name := "insert-client"
	mock.ExpectQuery("SELECT resume_token FROM resume_tokens").
		WithArgs(client1Name).
		WillReturnRows(sqlmock.NewRows([]string{"resume_token"}).
			AddRow(`{"eventID": 0, "timestamp": "2025-01-01T00:00:00Z"}`))

	pipelineFilter1, err := NewPipelineFilter([]any{
		map[string]any{
			"$match": map[string]any{
				"operationType": "insert",
			},
		},
	})
	require.NoError(t, err)

	watcher1 := &PostgreSQLChangeStreamWatcher{
		db:             db,
		clientName:     client1Name,
		tableName:      tableName,
		events:         make(chan datastore.EventWithToken, 10),
		stopCh:         make(chan struct{}),
		pipelineFilter: pipelineFilter1,
	}

	err = watcher1.loadResumePosition(ctx)
	require.NoError(t, err)

	// Client 2: only accepts UPDATE operations
	client2Name := "update-client"
	mock.ExpectQuery("SELECT resume_token FROM resume_tokens").
		WithArgs(client2Name).
		WillReturnRows(sqlmock.NewRows([]string{"resume_token"}).
			AddRow(`{"eventID": 0, "timestamp": "2025-01-01T00:00:00Z"}`))

	pipelineFilter2, err := NewPipelineFilter([]any{
		map[string]any{
			"$match": map[string]any{
				"operationType": "update",
			},
		},
	})
	require.NoError(t, err)

	watcher2 := &PostgreSQLChangeStreamWatcher{
		db:             db,
		clientName:     client2Name,
		tableName:      tableName,
		events:         make(chan datastore.EventWithToken, 10),
		stopCh:         make(chan struct{}),
		pipelineFilter: pipelineFilter2,
	}

	err = watcher2.loadResumePosition(ctx)
	require.NoError(t, err)

	// Create mixed events
	events := []datastore.EventWithToken{
		{
			Event: map[string]any{
				"_id":           map[string]any{"_data": "1"},
				"operationType": "insert",
				"fullDocument":  map[string]any{"id": "1"},
			},
			ResumeToken: []byte("1"),
		},
		{
			Event: map[string]any{
				"_id":           map[string]any{"_data": "2"},
				"operationType": "update",
				"fullDocument":  map[string]any{"id": "2"},
			},
			ResumeToken: []byte("2"),
		},
	}

	// Send to both watchers
	err = watcher1.sendEventsToChannel(ctx, events)
	require.NoError(t, err)
	err = watcher2.sendEventsToChannel(ctx, events)
	require.NoError(t, err)

	// Client 1 should only receive INSERT (event 1)
	select {
	case event := <-watcher1.events:
		assert.Equal(t, "insert", event.Event["operationType"])
		assert.Equal(t, []byte("1"), event.ResumeToken)
	case <-time.After(100 * time.Millisecond):
		t.Fatal("Client 1 should have received INSERT event")
	}

	// Client 1 should NOT receive UPDATE
	select {
	case <-watcher1.events:
		t.Fatal("Client 1 should NOT receive UPDATE event")
	case <-time.After(100 * time.Millisecond):
		// Expected
	}

	// Client 2 should only receive UPDATE (event 2)
	select {
	case event := <-watcher2.events:
		assert.Equal(t, "update", event.Event["operationType"])
		assert.Equal(t, []byte("2"), event.ResumeToken)
	case <-time.After(100 * time.Millisecond):
		t.Fatal("Client 2 should have received UPDATE event")
	}

	// Client 2 should NOT receive INSERT
	select {
	case <-watcher2.events:
		t.Fatal("Client 2 should NOT receive INSERT event")
	case <-time.After(100 * time.Millisecond):
		// Expected
	}

	// Now simulate each client calling MarkProcessed for their respective events
	// Client 1 marks event 1
	mock.ExpectExec("UPDATE datastore_changelog SET processed").
		WithArgs(int64(1), tableName).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec("INSERT INTO resume_tokens").
		WillReturnResult(sqlmock.NewResult(0, 1))

	err = watcher1.MarkProcessed(ctx, []byte("1"))
	require.NoError(t, err)
	assert.Equal(t, int64(2), watcher1.lastEventID, "Client 1 should retain bookmark advanced through filtered event 2")

	// Client 2 marks event 2
	mock.ExpectExec("UPDATE datastore_changelog SET processed").
		WithArgs(int64(2), tableName).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec("INSERT INTO resume_tokens").
		WillReturnResult(sqlmock.NewResult(0, 1))

	err = watcher2.MarkProcessed(ctx, []byte("2"))
	require.NoError(t, err)
	assert.Equal(t, int64(2), watcher2.lastEventID)

	// Verify each client has independent resume positions. Client 1 has already
	// advanced through filtered event 2, so MarkProcessed for event 1 must not
	// move its bookmark backwards.
	assert.Equal(t, int64(2), watcher1.lastEventID, "Client 1 should stay advanced through filtered event 2")
	assert.Equal(t, int64(2), watcher2.lastEventID, "Client 2 should be at event 2")

	assert.NoError(t, mock.ExpectationsWereMet())
}

// An acknowledgment for an unread row validates the row but cannot advance the cursor.
func TestMarkProcessed_UnreadAcknowledgment_PreservesCursor(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()

	ctx := context.Background()
	clientName := "test-client"
	tableName := "test_table"

	watcher := &PostgreSQLChangeStreamWatcher{
		db:          db,
		clientName:  clientName,
		tableName:   tableName,
		lastEventID: 0,
	}

	// Verify the event timestamp before updating the checkpoint.
	mock.ExpectQuery("SELECT changed_at FROM datastore_changelog").
		WithArgs(int64(42)).
		WillReturnRows(sqlmock.NewRows([]string{"changed_at"}).AddRow(
			time.Date(2025, 1, 1, 0, 0, 42, 0, time.UTC)))

	// Mock the UPDATE datastore_changelog query
	mock.ExpectExec("UPDATE datastore_changelog SET processed = TRUE").
		WithArgs(int64(42), tableName).
		WillReturnResult(sqlmock.NewResult(0, 1))

	// Mock the saveResumePosition INSERT/UPDATE
	mock.ExpectExec("INSERT INTO resume_tokens").
		WithArgs(clientName, checkpointJSON(t, time.Time{}, 0)).
		WillReturnResult(sqlmock.NewResult(0, 1))

	err = watcher.MarkProcessed(ctx, []byte("42"))
	require.NoError(t, err)

	assert.Zero(t, watcher.lastEventID)
	assert.True(t, watcher.lastTimestamp.IsZero())
	assert.Zero(t, watcher.highestReadEventID)

	assert.NoError(t, mock.ExpectationsWereMet())
}

// TestEmptyTokenDoesNotUpdateResumePosition verifies that calling
// MarkProcessed with an empty token uses the current lastEventID.
func TestEmptyTokenDoesNotUpdateResumePosition(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()

	ctx := context.Background()
	watcher := &PostgreSQLChangeStreamWatcher{
		db:          db,
		lastEventID: 5,
		tableName:   "health_events",
		clientName:  "test-client",
	}

	// Expect UPDATE query using lastEventID when token is empty
	mock.ExpectExec(`UPDATE datastore_changelog`).
		WithArgs(5, "health_events").
		WillReturnResult(sqlmock.NewResult(0, 1))

	// Expect saveResumePosition - it takes client_name and resume_token (JSON)
	mock.ExpectExec(`INSERT INTO resume_tokens`).
		WithArgs("test-client", sqlmock.AnyArg()). // AnyArg for the JSON token
		WillReturnResult(sqlmock.NewResult(0, 1))

	// Call with empty token - should use lastEventID
	err = watcher.MarkProcessed(ctx, []byte{})
	require.NoError(t, err)

	// lastEventID should remain 5
	assert.Equal(t, int64(5), watcher.lastEventID,
		"lastEventID should be 5")

	assert.NoError(t, mock.ExpectationsWereMet())
}

// TestMultipleFilteredEventsAdvancePosition verifies that when MULTIPLE events
// are filtered in a batch, lastEventID advances to the LAST event ID.
// This simulates the real-world scenario from CI logs where 11 events were filtered.
func TestMultipleFilteredEventsAdvancePosition(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()

	ctx := context.Background()
	clientName := "test-client"
	tableName := "test_table"

	// Mock loadResumePosition - start from event ID 917 (like in the CI logs)
	mock.ExpectQuery("SELECT resume_token FROM resume_tokens").
		WithArgs(clientName).
		WillReturnRows(sqlmock.NewRows([]string{"resume_token"}).
			AddRow(`{"eventID": 917, "timestamp": "2025-01-01T00:00:00Z"}`))

	// Create a pipeline filter that rejects all events
	pipelineFilter, err := NewPipelineFilter([]any{
		map[string]any{
			"$match": map[string]any{
				"fullDocument.nodeName": "nonexistent-node", // Reject all
			},
		},
	})
	require.NoError(t, err)

	watcher := &PostgreSQLChangeStreamWatcher{
		db:             db,
		clientName:     clientName,
		tableName:      tableName,
		events:         make(chan datastore.EventWithToken, 100),
		stopCh:         make(chan struct{}),
		lastEventID:    917,
		pipelineFilter: pipelineFilter,
	}

	err = watcher.loadResumePosition(ctx)
	require.NoError(t, err)
	assert.Equal(t, int64(917), watcher.lastEventID)

	// Simulate 11 events (IDs 918-928) being fetched and ALL filtered
	// This matches the exact scenario from the CI logs
	events := make([]datastore.EventWithToken, 11)
	for i := range 11 {
		eventID := 918 + i
		eventIDStr := fmt.Sprintf("%d", eventID)
		events[i] = datastore.EventWithToken{
			Event: map[string]any{
				"_id":           map[string]any{"_data": eventIDStr},
				"operationType": "insert",
				"fullDocument": map[string]any{
					"nodeName": "nvsentinel-worker2", // Doesn't match filter
					"id":       uuid.New().String(),
				},
			},
			ResumeToken: []byte(eventIDStr),
		}
	}

	// Send all 11 events through the filter
	err = watcher.sendEventsToChannel(ctx, events)
	require.NoError(t, err)

	// Verify NO events were sent to channel (all filtered)
	select {
	case <-watcher.events:
		t.Fatal("All events should have been filtered out")
	case <-time.After(100 * time.Millisecond):
		// Expected - all events filtered
	}

	// 🔥 CRITICAL: lastEventID must advance to 928 (last event in batch)
	// BEFORE FIX: Would stay at 917, causing infinite re-fetch
	// AFTER FIX: Advances to 928, next poll fetches WHERE id > 928
	assert.Equal(t, int64(928), watcher.lastEventID,
		"lastEventID must advance to LAST event ID (928) even when all 11 events filtered")

	assert.NoError(t, mock.ExpectationsWereMet())
}

// TestMixedFilteredAndPassedEvents verifies that when some events are filtered
// and some pass, lastEventID advances correctly through ALL events.
func TestMixedFilteredAndPassedEvents(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()

	ctx := context.Background()
	clientName := "test-client"
	tableName := "test_table"

	// Mock loadResumePosition
	mock.ExpectQuery("SELECT resume_token FROM resume_tokens").
		WithArgs(clientName).
		WillReturnRows(sqlmock.NewRows([]string{"resume_token"}).
			AddRow(`{"eventID": 0, "timestamp": "2025-01-01T00:00:00Z"}`))

	// Create a pipeline filter that only accepts worker1 events
	pipelineFilter, err := NewPipelineFilter([]any{
		map[string]any{
			"$match": map[string]any{
				"fullDocument.nodeName": "worker1",
			},
		},
	})
	require.NoError(t, err)

	watcher := &PostgreSQLChangeStreamWatcher{
		db:             db,
		clientName:     clientName,
		tableName:      tableName,
		events:         make(chan datastore.EventWithToken, 100),
		stopCh:         make(chan struct{}),
		lastEventID:    0,
		pipelineFilter: pipelineFilter,
	}

	err = watcher.loadResumePosition(ctx)
	require.NoError(t, err)

	// Create events: worker2, worker1, worker2, worker1, worker2
	// Filter passes: NO, YES, NO, YES, NO
	events := []datastore.EventWithToken{
		{
			Event: map[string]any{
				"_id":           map[string]any{"_data": "1"},
				"operationType": "insert",
				"fullDocument":  map[string]any{"nodeName": "worker2", "id": "1"},
			},
			ResumeToken: []byte("1"),
		},
		{
			Event: map[string]any{
				"_id":           map[string]any{"_data": "2"},
				"operationType": "insert",
				"fullDocument":  map[string]any{"nodeName": "worker1", "id": "2"},
			},
			ResumeToken: []byte("2"),
		},
		{
			Event: map[string]any{
				"_id":           map[string]any{"_data": "3"},
				"operationType": "insert",
				"fullDocument":  map[string]any{"nodeName": "worker2", "id": "3"},
			},
			ResumeToken: []byte("3"),
		},
		{
			Event: map[string]any{
				"_id":           map[string]any{"_data": "4"},
				"operationType": "insert",
				"fullDocument":  map[string]any{"nodeName": "worker1", "id": "4"},
			},
			ResumeToken: []byte("4"),
		},
		{
			Event: map[string]any{
				"_id":           map[string]any{"_data": "5"},
				"operationType": "insert",
				"fullDocument":  map[string]any{"nodeName": "worker2", "id": "5"},
			},
			ResumeToken: []byte("5"),
		},
	}

	// Send all events
	err = watcher.sendEventsToChannel(ctx, events)
	require.NoError(t, err)

	// Should receive exactly 2 events (IDs 2 and 4)
	receivedEvents := make([]datastore.EventWithToken, 0, 2)
	timeout := time.After(200 * time.Millisecond)
	for len(receivedEvents) < 2 {
		select {
		case event := <-watcher.events:
			receivedEvents = append(receivedEvents, event)
		case <-timeout:
			t.Fatal("Timeout waiting for events")
		}
	}

	// Verify we received the correct events
	assert.Len(t, receivedEvents, 2)
	assert.Equal(t, []byte("2"), receivedEvents[0].ResumeToken)
	assert.Equal(t, []byte("4"), receivedEvents[1].ResumeToken)

	// No more events should be in the channel
	select {
	case <-watcher.events:
		t.Fatal("Should only receive 2 events")
	case <-time.After(100 * time.Millisecond):
		// Expected
	}

	// 🔥 CRITICAL: lastEventID must be 5 (last event ID processed)
	// Even though events 1, 3, 5 were filtered, position advances through ALL
	assert.Equal(t, int64(5), watcher.lastEventID,
		"lastEventID must advance to 5 (through all events including filtered)")

	assert.NoError(t, mock.ExpectationsWereMet())
}

func TestHandleNotification_OutOfOrderBelowBookmark_DeliversUnseenAndSkipsSeen(t *testing.T) {
	ctx := context.Background()
	tableName := "health_events"
	changedAt := time.Date(2026, 7, 8, 11, 32, 20, 0, time.UTC)
	seenAt := time.Now()

	tests := []struct {
		name                  string
		recentEventIDs        map[int64]time.Time
		recentEventSeq        []int64
		expectDelivery        bool
		expectRecentlySeen452 bool
		setupSQL              func(sqlmock.Sqlmock)
	}{
		{
			name:                  "unseen older notify is fetched and delivered",
			recentEventIDs:        map[int64]time.Time{453: seenAt},
			recentEventSeq:        []int64{453},
			expectDelivery:        true,
			expectRecentlySeen452: true,
			setupSQL: func(mock sqlmock.Sqlmock) {
				recordID := uuid.New().String()
				rows := sqlmock.NewRows([]string{"id", "record_id", "operation", "old_values", "new_values", "changed_at"}).
					AddRow(
						int64(452),
						recordID,
						"UPDATE",
						sql.NullString{Valid: true, String: `{"document":{"id":"` + recordID + `"}}`},
						sql.NullString{Valid: true, String: `{"document":{"id":"` + recordID + `","healtheventstatus":{"nodequarantined":"UnQuarantined"}}}`},
						changedAt,
					)
				mock.ExpectQuery("SELECT id, record_id, operation, old_values, new_values, changed_at").
					WithArgs(tableName, lookupIDs(452), changedAt.Add(time.Second), int64(453)).
					WillReturnRows(rows)
			},
		},
		{
			name:                  "recently seen older notify is skipped",
			recentEventIDs:        map[int64]time.Time{452: seenAt, 453: seenAt},
			recentEventSeq:        []int64{452, 453},
			expectDelivery:        false,
			expectRecentlySeen452: true,
			setupSQL:              func(sqlmock.Sqlmock) {},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()

			tt.setupSQL(mock)

			watcher := &PostgreSQLChangeStreamWatcher{
				db:             db,
				clientName:     "node-drainer",
				tableName:      tableName,
				events:         make(chan datastore.EventWithToken, 1),
				stopCh:         make(chan struct{}),
				lastEventID:    453,
				lastTimestamp:  changedAt.Add(time.Second),
				recentEventIDs: tt.recentEventIDs,
				recentEventSeq: tt.recentEventSeq,
			}

			err = watcher.handleNotification(ctx, &pq.Notification{
				Extra: `{"id":452,"table":"health_events","operation":"UPDATE"}`,
			})
			require.NoError(t, err)
			// handleNotification only records the id; the fetch loop fetches the row.
			require.NoError(t, watcher.fetchNotifiedRows(ctx))

			select {
			case event := <-watcher.events:
				require.True(t, tt.expectDelivery, "did not expect event delivery")
				assert.Equal(t, []byte("452"), event.ResumeToken)
			case <-time.After(100 * time.Millisecond):
				require.False(t, tt.expectDelivery, "expected out-of-order changelog row to be delivered")
			}

			assert.Equal(t, int64(453), watcher.lastEventID, "bookmark must not move backwards")

			_, recentlySeen452 := watcher.recentEventIDs[452]
			assert.Equal(t, tt.expectRecentlySeen452, recentlySeen452)
			assert.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestHandleNotification_NewerNotifyFetchesExactRowBeforeTimestampCursor(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()

	ctx := context.Background()
	tableName := "health_events"
	changedAt := time.Date(2026, 7, 13, 5, 19, 7, 0, time.UTC)
	recordID := uuid.New().String()

	watcher := &PostgreSQLChangeStreamWatcher{
		db:             db,
		clientName:     "node-drainer",
		tableName:      tableName,
		events:         make(chan datastore.EventWithToken, 1),
		stopCh:         make(chan struct{}),
		lastEventID:    451,
		lastTimestamp:  changedAt.Add(time.Second),
		recentEventIDs: map[int64]time.Time{451: time.Now()},
		recentEventSeq: []int64{451},
	}

	notifiedRows := sqlmock.NewRows([]string{"id", "record_id", "operation", "old_values", "new_values", "changed_at"}).
		AddRow(
			int64(452),
			recordID,
			"UPDATE",
			sql.NullString{Valid: true, String: `{"document":{"id":"` + recordID + `"}}`},
			sql.NullString{Valid: true, String: `{"document":{"id":"` + recordID + `","healtheventstatus":{"nodequarantined":"UnQuarantined"}}}`},
			changedAt,
		)
	mock.ExpectQuery("SELECT id, record_id, operation, old_values, new_values, changed_at").
		WithArgs(tableName, lookupIDs(452), changedAt.Add(time.Second), int64(451)).
		WillReturnRows(notifiedRows)

	// The normal timestamp cursor would miss the notified row because its changed_at
	// is behind the current bookmark timestamp, so it is fetched by id. It is a late
	// commit, and delivering it must not move the cursor back to its older changed_at
	// (the guarantee from #1469).

	err = watcher.handleNotification(ctx, &pq.Notification{
		Extra: `{"id":452,"table":"health_events","operation":"UPDATE"}`,
	})
	require.NoError(t, err)
	// handleNotification only records the id; the fetch loop fetches the row.
	require.NoError(t, watcher.fetchNotifiedRows(ctx))

	select {
	case event := <-watcher.events:
		assert.Equal(t, []byte("452"), event.ResumeToken)
	case <-time.After(100 * time.Millisecond):
		t.Fatal("expected notified changelog row to be delivered")
	}

	// Before the cursor followed poll order, it moved to (changedAt, 452) here: behind rows
	// already read, which the next poll then read again.
	assert.Equal(t, changedAt.Add(time.Second), watcher.lastTimestamp, "a late row must not move the cursor back")
	assert.Equal(t, int64(451), watcher.lastEventID)
	assert.Contains(t, watcher.recentEventIDs, int64(452))
	assert.NoError(t, mock.ExpectationsWereMet())
}

// healthEventRow adds a changelog row for health_events with an empty document.
func healthEventRow(rows *sqlmock.Rows, id int64, changedAt time.Time) *sqlmock.Rows {
	return rows.AddRow(id, fmt.Sprintf("record-%d", id), "INSERT", nil, `{"document":{}}`, changedAt)
}

// pollHighIDEarlyRowFirst runs one poll that returns row 151 first, because its changed_at is
// the earliest, and then rows 1 to 3. A writer that started first but got its changelog id
// last leaves such a row: changed_at is when the transaction started, and the id is taken
// when the changelog trigger runs at the end of the statement.
func pollHighIDEarlyRowFirst(
	t *testing.T, mock sqlmock.Sqlmock, watcher *PostgreSQLChangeStreamWatcher, base time.Time,
) {
	t.Helper()

	rows := changelogRows()
	healthEventRow(rows, 151, base.Add(500*time.Millisecond))

	for id := int64(1); id <= 3; id++ {
		healthEventRow(rows, id, base.Add(time.Duration(id)*time.Second))
	}

	mock.ExpectQuery(changelogQuery).
		WithArgs(healthEventsTable, base, int64(0)).
		WillReturnRows(rows)

	require.NoError(t, watcher.fetchNewChanges(context.Background()))
}

func drainTokens(watcher *PostgreSQLChangeStreamWatcher) []string {
	var tokens []string

	for len(watcher.events) > 0 {
		tokens = append(tokens, string((<-watcher.events).ResumeToken))
	}

	return tokens
}

// After a batch whose first row has the highest id and the earliest changed_at, the cursor must
// be the last row read, so the next poll starts after it. With the old id-only rule the cursor
// stayed at (row 151's changed_at, 151): the next poll read rows 1 to 3 again, and with a full
// batch of such rows no poll ever got past them.
func TestFetchNewChanges_HighIDEarlyRow_CursorFollowsPollOrder(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()

	base := time.Date(2026, 11, 1, 9, 0, 0, 0, time.UTC)
	watcher := NewPostgreSQLChangeStreamWatcher(db, "test-client", healthEventsTable, "", ModePolling)
	watcher.lastTimestamp = base

	pollHighIDEarlyRowFirst(t, mock, watcher, base)

	assert.Equal(t, base.Add(3*time.Second), watcher.lastTimestamp)
	assert.Equal(t, int64(3), watcher.lastEventID)

	mock.ExpectQuery(changelogQuery).
		WithArgs(healthEventsTable, base.Add(3*time.Second), int64(3)).
		WillReturnRows(healthEventRow(changelogRows(), 4, base.Add(4*time.Second)))

	require.NoError(t, watcher.fetchNewChanges(context.Background()))

	assert.Equal(t, []string{"151", "1", "2", "3", "4"}, drainTokens(watcher))
	assert.Equal(t, base.Add(4*time.Second), watcher.lastTimestamp)
	assert.Equal(t, int64(4), watcher.lastEventID)
	assert.NoError(t, mock.ExpectationsWereMet())
}

// A full batch of rows behind a high-id early row is what stalled the stream for good. With the
// old id rule the cursor stayed on row 151, the next batch was rows 1 to 100, all with lower ids,
// and every poll after that returned the same 100 rows, so rows 101 to 150 were never delivered.
// Each poll here gets what the real query returns for the position the watcher asks from: the
// first 100 rows after it in (changed_at, id) order.
func TestFetchNewChanges_FullBatchBehindHighIDRow_StreamDrains(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()

	const pollLimit = 100 // the LIMIT in fetchNewChanges

	type position struct {
		changedAt time.Time
		id        int64
	}

	base := time.Date(2026, 11, 1, 9, 0, 0, 0, time.UTC)
	watcher := NewPostgreSQLChangeStreamWatcher(db, "test-client", healthEventsTable, "", ModePolling)
	watcher.lastTimestamp = base

	// The changelog in poll order: row 151 has the earliest changed_at, then rows 1 to 150.
	at := func(id int64) time.Time { return base.Add(time.Duration(id) * time.Second) }
	changelog := []position{{changedAt: base.Add(500 * time.Millisecond), id: 151}}

	for id := int64(1); id <= 150; id++ {
		changelog = append(changelog, position{changedAt: at(id), id: id})
	}

	var (
		polledFrom []position
		delivered  []string
	)

	for range 3 {
		from := position{changedAt: watcher.lastTimestamp, id: watcher.lastEventID}
		polledFrom = append(polledFrom, from)

		batch, n := changelogRows(), 0

		for _, row := range changelog {
			afterFrom := row.changedAt.After(from.changedAt) ||
				(row.changedAt.Equal(from.changedAt) && row.id > from.id)
			if afterFrom && n < pollLimit {
				healthEventRow(batch, row.id, row.changedAt)
				n++
			}
		}

		mock.ExpectQuery(changelogQuery).
			WithArgs(healthEventsTable, from.changedAt, from.id).
			WillReturnRows(batch)

		require.NoError(t, watcher.fetchNewChanges(context.Background()))

		delivered = append(delivered, drainTokens(watcher)...)
	}

	// The first batch is row 151 and rows 1 to 99, so the next poll starts after row 99. The
	// second batch is rows 100 to 150, and the third poll finds nothing after row 150.
	assert.Equal(t, []position{{base, 0}, {at(99), 99}, {at(150), 150}}, polledFrom)

	unique := make(map[string]struct{}, len(delivered))
	for _, token := range delivered {
		unique[token] = struct{}{}
	}

	assert.Equal(t, len(changelog), len(unique), "rows delivered")
	assert.Equal(t, len(changelog), len(delivered), "deliveries")
	assert.NoError(t, mock.ExpectationsWereMet())
}

// Rows that share a changed_at move the cursor by id, and one with the same changed_at and a
// lower id, delivered late from its NOTIFY, does not move it back.
func TestAdvancePosition_EqualChangedAt_OrdersByID(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()

	ctx := context.Background()
	same := time.Date(2026, 11, 1, 9, 0, 0, 123000000, time.UTC)
	watcher := NewPostgreSQLChangeStreamWatcher(db, "test-client", healthEventsTable, "", ModePolling)
	watcher.lastTimestamp = same
	watcher.lastEventID = 5

	mock.ExpectQuery(changelogQuery).
		WithArgs(healthEventsTable, same, int64(5)).
		WillReturnRows(healthEventRow(healthEventRow(changelogRows(), 6, same), 7, same))

	require.NoError(t, watcher.fetchNewChanges(ctx))
	assert.Equal(t, same, watcher.lastTimestamp)
	assert.Equal(t, int64(7), watcher.lastEventID)

	mock.ExpectQuery(changelogQuery).
		WithArgs(healthEventsTable, lookupIDs(4), same, int64(7)).
		WillReturnRows(healthEventRow(changelogRows(), 4, same))

	watcher.addNotifiedID(4)
	require.NoError(t, watcher.fetchNotifiedRows(ctx))
	assert.Equal(t, same, watcher.lastTimestamp)
	assert.Equal(t, int64(7), watcher.lastEventID)

	mock.ExpectQuery(changelogQuery).
		WithArgs(healthEventsTable, same, int64(7)).
		WillReturnRows(changelogRows())

	require.NoError(t, watcher.fetchNewChanges(ctx))
	assert.Equal(t, []string{"6", "7", "4"}, drainTokens(watcher))
	assert.NoError(t, mock.ExpectationsWereMet())
}

func TestPositionAfter_OrdersByChangedAtThenID(t *testing.T) {
	cursorTS := time.Date(2026, 11, 1, 9, 0, 0, 0, time.UTC)

	tests := []struct {
		name string
		ts   time.Time
		id   int64
		want bool
	}{
		{name: "later changed_at, lower id", ts: cursorTS.Add(time.Microsecond), id: 1, want: true},
		{name: "earlier changed_at, higher id", ts: cursorTS.Add(-time.Microsecond), id: 1000, want: false},
		{name: "same changed_at, higher id", ts: cursorTS, id: 11, want: true},
		{name: "same changed_at, same id", ts: cursorTS, id: 10, want: false},
		{name: "same changed_at, lower id", ts: cursorTS, id: 9, want: false},
		{name: "same instant in another zone, higher id", ts: cursorTS.In(time.FixedZone("UTC-5", -5*3600)), id: 11, want: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, positionAfter(tt.ts, tt.id, cursorTS, 10))
		})
	}
}

// Acknowledging row 151 after the batch above must not move the cursor back to it: its id is
// above the cursor's, but its changed_at is behind rows already read, and the next poll would
// deliver them again. The ack must not look the row up either. The watcher has read it, so the
// cursor is already past it, and by the time the ack comes the row may have been purged, which
// would fail the ack for good. sqlmock rejects any statement it isn't told to expect, so a
// lookup here fails the test. The saved position stays strictly before pending row 1.
func TestMarkProcessed_ReadHighIDEarlyRow_AcksWithoutLookupAndKeepsCursor(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()

	ctx := context.Background()
	base := time.Date(2026, 11, 1, 9, 0, 0, 0, time.UTC)
	watcher := NewPostgreSQLChangeStreamWatcher(db, "test-client", healthEventsTable, "", ModePolling)
	watcher.lastTimestamp = base

	pollHighIDEarlyRowFirst(t, mock, watcher, base)

	mock.ExpectExec("UPDATE datastore_changelog SET processed").
		WithArgs(int64(151), healthEventsTable).
		WillReturnResult(sqlmock.NewResult(0, 1))

	tokenJSON, err := json.Marshal(map[string]any{
		"timestamp": base.Add(time.Second).Format(time.RFC3339Nano), "eventID": int64(0),
	})
	require.NoError(t, err)
	mock.ExpectExec("INSERT INTO resume_tokens").
		WithArgs("test-client", tokenJSON).
		WillReturnResult(sqlmock.NewResult(0, 1))

	require.NoError(t, watcher.MarkProcessed(ctx, []byte("151")))
	assert.Equal(t, base.Add(3*time.Second), watcher.lastTimestamp)
	assert.Equal(t, int64(3), watcher.lastEventID)

	mock.ExpectQuery(changelogQuery).
		WithArgs(healthEventsTable, base.Add(3*time.Second), int64(3)).
		WillReturnRows(changelogRows())

	require.NoError(t, watcher.fetchNewChanges(ctx))
	assert.Equal(t, []string{"151", "1", "2", "3"}, drainTokens(watcher))
	assert.NoError(t, mock.ExpectationsWereMet())
}

// After a restart the watcher resumes from the saved token. An ack for a row at or below the
// token's id must not look the row up: it was read before the restart and may be purged. An ack
// above it is validated, but cannot advance the cursor or read high-water mark.
func TestMarkProcessed_AfterResume_AcksAtOrBelowTokenIDWithoutLookup(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()

	ctx := context.Background()
	base := time.Date(2026, 11, 1, 9, 0, 0, 0, time.UTC)
	watcher := NewPostgreSQLChangeStreamWatcher(db, "test-client", healthEventsTable, "", ModePolling)

	mock.ExpectQuery("SELECT resume_token FROM resume_tokens").
		WithArgs("test-client").
		WillReturnRows(sqlmock.NewRows([]string{"resume_token"}).
			AddRow(`{"eventID": 42, "timestamp": "2026-11-01T09:00:00Z"}`))
	require.NoError(t, watcher.loadResumePosition(ctx))

	savedToken := func(ts time.Time, id int64) []byte {
		t.Helper()

		tokenJSON, err := json.Marshal(map[string]any{"timestamp": ts.Format(time.RFC3339Nano), "eventID": id})
		require.NoError(t, err)

		return tokenJSON
	}

	// Row 42 was read before the restart: no lookup, and the cursor stays.
	mock.ExpectExec("UPDATE datastore_changelog SET processed").
		WithArgs(int64(42), healthEventsTable).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec("INSERT INTO resume_tokens").
		WithArgs("test-client", savedToken(base, 42)).
		WillReturnResult(sqlmock.NewResult(0, 1))

	require.NoError(t, watcher.MarkProcessed(ctx, []byte("42")))
	assert.Equal(t, base, watcher.lastTimestamp)
	assert.Equal(t, int64(42), watcher.lastEventID)

	// Row 43 was not read: validate it without advancing either read position.
	mock.ExpectQuery("SELECT changed_at FROM datastore_changelog").
		WithArgs(int64(43)).
		WillReturnRows(sqlmock.NewRows([]string{"changed_at"}).AddRow(base.Add(time.Second)))
	mock.ExpectExec("UPDATE datastore_changelog SET processed").
		WithArgs(int64(43), healthEventsTable).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec("INSERT INTO resume_tokens").
		WithArgs("test-client", savedToken(base, 42)).
		WillReturnResult(sqlmock.NewResult(0, 1))

	require.NoError(t, watcher.MarkProcessed(ctx, []byte("43")))
	assert.Equal(t, base, watcher.lastTimestamp)
	assert.Equal(t, int64(42), watcher.lastEventID)
	assert.Equal(t, int64(42), watcher.highestReadEventID)
	assert.NoError(t, mock.ExpectationsWereMet())
}

// An ack for a row this watcher hasn't read, such as one from before a restart, needs the row's
// changed_at validated. If that lookup fails, the ack must fail without writing a checkpoint.
// After pollHighIDEarlyRowFirst the cursor's id is 3, below an id already read.
func TestMarkProcessed_UnreadRowLookupFails_ReturnsErrorAndKeepsCursor(t *testing.T) {
	tests := []struct {
		name    string
		respond func(*sqlmock.ExpectedQuery)
		wantErr error
	}{
		{
			name:    "row missing",
			respond: func(q *sqlmock.ExpectedQuery) { q.WillReturnRows(sqlmock.NewRows([]string{"changed_at"})) },
			wantErr: sql.ErrNoRows,
		},
		{
			name:    "query fails",
			respond: func(q *sqlmock.ExpectedQuery) { q.WillReturnError(sql.ErrConnDone) },
			wantErr: sql.ErrConnDone,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()

			ctx := context.Background()
			base := time.Date(2026, 11, 1, 9, 0, 0, 0, time.UTC)
			watcher := NewPostgreSQLChangeStreamWatcher(db, "test-client", healthEventsTable, "", ModePolling)
			watcher.lastTimestamp = base

			pollHighIDEarlyRowFirst(t, mock, watcher, base)

			// No UPDATE and no save are expected, and sqlmock rejects any statement it doesn't expect.
			tt.respond(mock.ExpectQuery("SELECT changed_at FROM datastore_changelog").WithArgs(int64(200)))

			require.ErrorIs(t, watcher.MarkProcessed(ctx, []byte("200")), tt.wantErr)
			assert.Equal(t, base.Add(3*time.Second), watcher.lastTimestamp)
			assert.Equal(t, int64(3), watcher.lastEventID)

			mock.ExpectQuery(changelogQuery).
				WithArgs(healthEventsTable, base.Add(3*time.Second), int64(3)).
				WillReturnRows(changelogRows())

			require.NoError(t, watcher.fetchNewChanges(ctx))
			assert.Equal(t, []string{"151", "1", "2", "3"}, drainTokens(watcher))
			assert.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

// The NOTIFY for row 151 can arrive after a poll has read it. Its id is above the cursor's, but
// the row was read, so it must not be fetched and delivered again.
func TestHandleNotification_ReadRowAboveCursorID_IsSkipped(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()

	base := time.Date(2026, 11, 1, 9, 0, 0, 0, time.UTC)
	watcher := NewPostgreSQLChangeStreamWatcher(db, "test-client", healthEventsTable, "", ModePolling)
	watcher.lastTimestamp = base

	pollHighIDEarlyRowFirst(t, mock, watcher, base)

	require.NoError(t, watcher.handleNotification(context.Background(), &pq.Notification{
		Extra: `{"id":151,"table":"health_events","operation":"INSERT"}`,
	}))
	// handleNotification only records the id; the fetch loop fetches the row. sqlmock fails a
	// lookup it isn't told to expect.
	require.NoError(t, watcher.fetchNotifiedRows(context.Background()))

	assert.Equal(t, []string{"151", "1", "2", "3"}, drainTokens(watcher))
	assert.Equal(t, base.Add(3*time.Second), watcher.lastTimestamp)
	assert.Equal(t, int64(3), watcher.lastEventID)
	assert.NoError(t, mock.ExpectationsWereMet())
}

// TestFilteredEventsDoNotBlockChannel verifies that filtered events
// don't consume channel buffer space (regression test for potential deadlock).
func TestFilteredEventsDoNotBlockChannel(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()

	ctx := context.Background()
	clientName := "test-client"
	tableName := "test_table"

	// Mock loadResumePosition
	mock.ExpectQuery("SELECT resume_token FROM resume_tokens").
		WithArgs(clientName).
		WillReturnRows(sqlmock.NewRows([]string{"resume_token"}).
			AddRow(`{"eventID": 0, "timestamp": "2025-01-01T00:00:00Z"}`))

	// Create a pipeline filter that only accepts worker1
	pipelineFilter, err := NewPipelineFilter([]any{
		map[string]any{
			"$match": map[string]any{
				"fullDocument.nodeName": "worker1",
			},
		},
	})
	require.NoError(t, err)

	// Create watcher with SMALL channel buffer
	watcher := &PostgreSQLChangeStreamWatcher{
		db:             db,
		clientName:     clientName,
		tableName:      tableName,
		events:         make(chan datastore.EventWithToken, 2), // Only 2 slots!
		stopCh:         make(chan struct{}),
		lastEventID:    0,
		pipelineFilter: pipelineFilter,
	}

	err = watcher.loadResumePosition(ctx)
	require.NoError(t, err)

	// Create 100 events: 98 worker2 (filtered), 2 worker1 (passed)
	events := make([]datastore.EventWithToken, 100)
	for i := range 100 {
		nodeName := "worker2" // Default: filtered
		if i == 50 || i == 99 {
			nodeName = "worker1" // Only 2 pass
		}
		eventIDStr := fmt.Sprintf("%d", i+1)
		events[i] = datastore.EventWithToken{
			Event: map[string]any{
				"_id":           map[string]any{"_data": eventIDStr},
				"operationType": "insert",
				"fullDocument":  map[string]any{"nodeName": nodeName, "id": eventIDStr},
			},
			ResumeToken: []byte(eventIDStr),
		}
	}

	// Send all 100 events - should NOT block even though channel buffer is only 2
	// because filtered events don't go into the channel
	err = watcher.sendEventsToChannel(ctx, events)
	require.NoError(t, err, "sendEventsToChannel should not block on filtered events")

	// Verify we can receive the 2 passed events
	event1 := <-watcher.events
	event2 := <-watcher.events
	assert.Equal(t, []byte("51"), event1.ResumeToken)  // Event 51 (index 50)
	assert.Equal(t, []byte("100"), event2.ResumeToken) // Event 100 (index 99)

	// lastEventID should be 100 (last event processed, regardless of filtering)
	assert.Equal(t, int64(100), watcher.lastEventID)

	assert.NoError(t, mock.ExpectationsWereMet())
}

// TestSimulateRealWorldCIScenario simulates the EXACT scenario from CI logs:
// - 11 events (IDs 918-928) inserted for worker2 with various XID errors
// - All events filtered because test only listens for specific events
// - Before fix: deadlock (6+ minute delays)
// - After fix: position advances, next poll skips filtered events
func TestSimulateRealWorldCIScenario(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()

	ctx := context.Background()
	clientName := "health-events-analyzer"
	tableName := "health_events"

	// Mock loadResumePosition - start from 917 (like CI logs)
	mock.ExpectQuery("SELECT resume_token FROM resume_tokens").
		WithArgs(clientName).
		WillReturnRows(sqlmock.NewRows([]string{"resume_token"}).
			AddRow(`{"eventID": 917, "timestamp": "2025-11-23T14:33:48Z"}`))

	// Create pipeline filter matching the test setup
	// Tests use pipeline filters to only listen for specific node names or check names
	pipelineFilter, err := NewPipelineFilter([]any{
		map[string]any{
			"$match": map[string]any{
				"fullDocument.healthevent.checkName": "SpecificCheck", // Rejects all test events
			},
		},
	})
	require.NoError(t, err)

	watcher := &PostgreSQLChangeStreamWatcher{
		db:             db,
		clientName:     clientName,
		tableName:      tableName,
		events:         make(chan datastore.EventWithToken, 100),
		stopCh:         make(chan struct{}),
		lastEventID:    917,
		pipelineFilter: pipelineFilter,
		pollInterval:   500 * time.Millisecond,
	}

	err = watcher.loadResumePosition(ctx)
	require.NoError(t, err)

	// Simulate the EXACT 11 events from CI logs (IDs 918-928)
	// All are XID errors for worker2 with checkName="MultipleRemediations"
	events := []datastore.EventWithToken{
		// Event 918: XID 119
		{
			Event: map[string]any{
				"_id":           map[string]any{"_data": "918"},
				"operationType": "insert",
				"fullDocument": map[string]any{
					"id": "415d3b13-0ac3-4a52-a0ce-b6ac0e0468fd",
					"healthevent": map[string]any{
						"checkName": "MultipleRemediations", // Doesn't match filter
						"errorCode": []any{"119"},
						"nodeName":  "nvsentinel-worker2",
					},
				},
			},
			ResumeToken: []byte("918"),
		},
		// Event 919: XID 79
		{
			Event: map[string]any{
				"_id":           map[string]any{"_data": "919"},
				"operationType": "insert",
				"fullDocument": map[string]any{
					"id": "c9eee1f2-f52f-405e-b934-9b73b2b73fdb",
					"healthevent": map[string]any{
						"checkName": "MultipleRemediations",
						"errorCode": []any{"79"},
						"nodeName":  "nvsentinel-worker2",
					},
				},
			},
			ResumeToken: []byte("919"),
		},
		// Events 920-928 (abbreviated for brevity, but same pattern)
		{Event: buildTestHealthEvent("920"), ResumeToken: []byte("920")},
		{Event: buildTestHealthEvent("921"), ResumeToken: []byte("921")},
		{Event: buildTestHealthEvent("922"), ResumeToken: []byte("922")},
		{Event: buildTestHealthEvent("923"), ResumeToken: []byte("923")},
		{Event: buildTestHealthEvent("924"), ResumeToken: []byte("924")},
		{Event: buildTestHealthEvent("925"), ResumeToken: []byte("925")},
		{Event: buildTestHealthEvent("926"), ResumeToken: []byte("926")},
		{Event: buildTestHealthEvent("927"), ResumeToken: []byte("927")},
		{Event: buildTestHealthEvent("928"), ResumeToken: []byte("928")},
	}

	// BEFORE FIX: This would cause lastEventID to stay at 917
	// Next poll would re-fetch events 918-928 again (infinite loop)
	// CI logs showed 377+ second delays (6+ minutes)

	// AFTER FIX: lastEventID advances through all events
	err = watcher.sendEventsToChannel(ctx, events)
	require.NoError(t, err)

	// Verify NO events sent (all filtered)
	select {
	case <-watcher.events:
		t.Fatal("All events should be filtered")
	case <-time.After(100 * time.Millisecond):
		// Expected
	}

	// 🔥 THE FIX: lastEventID MUST be 928 (not 917)
	assert.Equal(t, int64(928), watcher.lastEventID,
		"lastEventID must advance to 928 to prevent re-fetching filtered events")

	// Simulate next poll cycle (after 500ms)
	// Query should use WHERE (changed_at, id) > ($2, $3)
	// This proves we won't re-fetch the same 11 events

	mock.ExpectQuery("SELECT id, record_id, operation, old_values, new_values, changed_at").
		WithArgs(tableName, sqlmock.AnyArg(), int64(928)). // ✅ Uses timestamp-based resume
		WillReturnRows(sqlmock.NewRows(
			[]string{"id", "record_id", "operation", "old_values", "new_values", "changed_at"}))
	// Empty result - no new events

	err = watcher.fetchNewChanges(ctx)
	require.NoError(t, err)

	// This proves the fix: next poll skipped events 918-928
	assert.NoError(t, mock.ExpectationsWereMet())
}

// Helper function to build test health events
func buildTestHealthEvent(id string) map[string]any {
	return map[string]any{
		"_id":           map[string]any{"_data": id},
		"operationType": "insert",
		"fullDocument": map[string]any{
			"id": uuid.New().String(),
			"healthevent": map[string]any{
				"checkName": "MultipleRemediations",
				"errorCode": []any{"999"},
				"nodeName":  "nvsentinel-worker2",
			},
		},
	}
}

// A failed channel delivery must leave the row available for the next poll.
func TestPositionDoesNotAdvanceBeforeChannelDelivery(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	watcher := &PostgreSQLChangeStreamWatcher{
		events:        make(chan datastore.EventWithToken, 1),
		stopCh:        make(chan struct{}),
		lastTimestamp: time.Date(2026, 11, 12, 0, 0, 0, 0, time.UTC),
		lastEventID:   1,
	}
	watcher.events <- datastore.EventWithToken{ResumeToken: []byte("buffered")}
	cancel()

	err := watcher.sendEventsToChannel(ctx, []datastore.EventWithToken{{
		Event:       map[string]any{"clusterTime": watcher.lastTimestamp.Add(time.Second)},
		ResumeToken: []byte("2"),
	}})
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, int64(1), watcher.lastEventID)
	require.Equal(t, time.Date(2026, 11, 12, 0, 0, 0, 0, time.UTC), watcher.lastTimestamp)
}

// TestRepeatedXIDRuleCIScenario recreates the EXACT scenario from CI run 19611652848
// where TestRepeatedXIDRule failed due to the filtering deadlock bug.
//
// CI SCENARIO:
// - Test: TestRepeatedXIDRule listens for checkName="RepeatedXidError"
// - Meanwhile: TestMultipleRemediationsNotTriggered injects events with checkName="MultipleRemediations"
// - health-events-analyzer's pipeline filter only matches "RepeatedXidError" events
// - Result: All 11 "MultipleRemediations" events (IDs 918-928) were filtered
// - BEFORE FIX: lastEventID stuck at 917 → infinite re-fetch → 6+ min delays → test timeout
// - AFTER FIX: lastEventID advances to 928 → position moves forward → test passes
func TestRepeatedXIDRuleCIScenario(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()

	ctx := context.Background()
	clientName := "health-events-analyzer"
	tableName := "health_events"

	// Start from lastEventID=917 (from CI logs: 14:33:48.046 events were inserted)
	mock.ExpectQuery("SELECT resume_token FROM resume_tokens").
		WithArgs(clientName).
		WillReturnRows(sqlmock.NewRows([]string{"resume_token"}).
			AddRow(`{"eventID": 917, "timestamp": "2025-11-23T14:33:48Z"}`))

	// TestRepeatedXIDRule sets up a pipeline filter to ONLY listen for RepeatedXidError events
	// This mimics the real aggregation pipeline used in the E2E test
	pipelineFilter, err := NewPipelineFilter([]any{
		map[string]any{
			"$match": map[string]any{
				"fullDocument.healthevent.checkName": "RepeatedXidError",
			},
		},
	})
	require.NoError(t, err)

	watcher := &PostgreSQLChangeStreamWatcher{
		db:             db,
		clientName:     clientName,
		tableName:      tableName,
		events:         make(chan datastore.EventWithToken, 100),
		stopCh:         make(chan struct{}),
		lastEventID:    917,
		pipelineFilter: pipelineFilter,
		pollInterval:   500 * time.Millisecond,
	}

	err = watcher.loadResumePosition(ctx)
	require.NoError(t, err)
	assert.Equal(t, int64(917), watcher.lastEventID, "Should start at 917 from resume token")

	// Recreate the EXACT 11 events from CI logs (14:33:48.046 - 14:33:48.066)
	// These are XID errors injected by TestMultipleRemediationsNotTriggered
	// with checkName="MultipleRemediations" (NOT "RepeatedXidError")
	events := []datastore.EventWithToken{
		// Event 918: XID 119 on GPU-22222222 at 14:33:48.046224Z
		{
			Event: map[string]any{
				"_id":           map[string]any{"_data": "918"},
				"clusterTime":   "2025-11-23T14:33:48.046224Z",
				"operationType": "insert",
				"fullDocument": map[string]any{
					"id": "415d3b13-0ac3-4a52-a0ce-b6ac0e0468fd",
					"healthevent": map[string]any{
						"checkName":         "MultipleRemediations", // ← NOT "RepeatedXidError"
						"nodeName":          "nvsentinel-worker2",
						"componentClass":    "GPU",
						"errorCode":         []any{"119"},
						"isFatal":           true,
						"message":           "kernel: NVRM: Xid (PCI:0002:00:00): 119",
						"recommendedAction": 5,
						"entitiesImpacted": []any{
							map[string]any{"entityType": "PCI", "entityValue": "0002:00:00"},
							map[string]any{"entityType": "GPU_UUID", "entityValue": "GPU-22222222-2222-2222-2222-222222222222"},
						},
					},
				},
			},
			ResumeToken: []byte("918"),
		},
		// Event 919: XID 79 on GPU-11111111 at 14:33:48.048263Z
		{
			Event: map[string]any{
				"_id":           map[string]any{"_data": "919"},
				"clusterTime":   "2025-11-23T14:33:48.048263Z",
				"operationType": "insert",
				"fullDocument": map[string]any{
					"id": "c9eee1f2-f52f-405e-b934-9b73b2b73fdb",
					"healthevent": map[string]any{
						"checkName":         "MultipleRemediations",
						"nodeName":          "nvsentinel-worker2",
						"componentClass":    "GPU",
						"errorCode":         []any{"79"},
						"isFatal":           true,
						"message":           "kernel: NVRM: Xid (PCI:0001:00:00): 79, GPU has fallen off the bus.",
						"recommendedAction": 5,
					},
				},
			},
			ResumeToken: []byte("919"),
		},
		// Event 920: XID 94 on GPU-00000000 at 14:33:48.050441Z
		{
			Event: map[string]any{
				"_id":           map[string]any{"_data": "920"},
				"clusterTime":   "2025-11-23T14:33:48.050441Z",
				"operationType": "insert",
				"fullDocument": map[string]any{
					"id": "5fd0f4a2-ea1b-4998-9eb3-74e6144b979a",
					"healthevent": map[string]any{
						"checkName":         "MultipleRemediations",
						"nodeName":          "nvsentinel-worker2",
						"errorCode":         []any{"94"},
						"isFatal":           true,
						"message":           "kernel: NVRM: Xid (PCI:0000:17:00): 94, Contained ECC error.",
						"recommendedAction": 5,
					},
				},
			},
			ResumeToken: []byte("920"),
		},
		// Events 921-928: Similar XID errors (13, 31, 62, 45, 45, 45, 45, 119)
		{Event: buildCIHealthEvent("921", "13"), ResumeToken: []byte("921")},
		{Event: buildCIHealthEvent("922", "31"), ResumeToken: []byte("922")},
		{Event: buildCIHealthEvent("923", "62"), ResumeToken: []byte("923")},
		{Event: buildCIHealthEvent("924", "45"), ResumeToken: []byte("924")},
		{Event: buildCIHealthEvent("925", "45"), ResumeToken: []byte("925")},
		{Event: buildCIHealthEvent("926", "45"), ResumeToken: []byte("926")},
		{Event: buildCIHealthEvent("927", "45"), ResumeToken: []byte("927")},
		{Event: buildCIHealthEvent("928", "119"), ResumeToken: []byte("928")},
	}

	t.Log("📊 CI SCENARIO: TestRepeatedXIDRule running, waiting for 'RepeatedXidError' events")
	t.Log("📊 Meanwhile: 11 'MultipleRemediations' events inserted (IDs 918-928)")
	t.Log("📊 Pipeline filter rejects all 11 events (wrong checkName)")

	// Send all 11 events through the pipeline filter
	err = watcher.sendEventsToChannel(ctx, events)
	require.NoError(t, err)

	// Verify NO events were sent to channel (all filtered)
	select {
	case <-watcher.events:
		t.Fatal("❌ All events should be filtered (wrong checkName)")
	case <-time.After(100 * time.Millisecond):
		t.Log("✅ All 11 events correctly filtered (checkName mismatch)")
	}

	// 🔥 THE CRITICAL ASSERTION 🔥
	// BEFORE FIX (CI run 19611652848):
	//   - lastEventID stuck at 917
	//   - Next poll: SELECT WHERE id > 917 → fetches 918-928 again
	//   - Logs: "latencyMs":376990 (6.3 minutes of re-fetching!)
	//   - Test timeout after 642 seconds
	//
	// AFTER FIX (current):
	//   - lastEventID = 928
	//   - Next poll: SELECT WHERE id > 928 → fetches new events (929+)
	//   - No infinite loop, test completes quickly
	assert.Equal(t, int64(928), watcher.lastEventID,
		"❌ BUG DETECTED: lastEventID must be 928 to prevent CI timeout!\n"+
			"BEFORE FIX: lastEventID=917 → infinite re-fetch → 6min+ delays\n"+
			"AFTER FIX: lastEventID=928 → position advances → test passes")

	t.Log("✅ Position advanced correctly: 917 → 928")
	t.Log("✅ Next poll will query: WHERE id > 928 (not 917)")
	t.Log("✅ CI timeout bug PREVENTED!")

	// Simulate the next poll cycle to prove we skip the filtered events
	// Note: Now uses timestamp-based resume (3 args: tableName, timestamp, eventID)
	mock.ExpectQuery("SELECT id, record_id, operation, old_values, new_values, changed_at").
		WithArgs(tableName, sqlmock.AnyArg(), int64(928)). // ✅ Uses 928, NOT 917
		WillReturnRows(sqlmock.NewRows(
			[]string{"id", "record_id", "operation", "old_values", "new_values", "changed_at"}))

	err = watcher.fetchNewChanges(ctx)
	require.NoError(t, err)

	t.Log("✅ Next poll correctly used WHERE id > 928")
	t.Log("✅ This test recreates and PREVENTS the exact CI failure from run 19611652848")

	assert.NoError(t, mock.ExpectationsWereMet())
}

// Helper function to build CI health events matching the exact structure from logs
func buildCIHealthEvent(id, errorCode string) map[string]any {
	return map[string]any{
		"_id":           map[string]any{"_data": id},
		"clusterTime":   fmt.Sprintf("2025-11-23T14:33:48.%sZ", id), // Approximate timestamp
		"operationType": "insert",
		"fullDocument": map[string]any{
			"id": uuid.New().String(),
			"healthevent": map[string]any{
				"checkName":         "MultipleRemediations", // NOT "RepeatedXidError"
				"nodeName":          "nvsentinel-worker2",
				"componentClass":    "GPU",
				"errorCode":         []any{errorCode},
				"isFatal":           true,
				"message":           fmt.Sprintf("kernel: NVRM: Xid error %s", errorCode),
				"recommendedAction": 5,
			},
		},
	}
}

func TestHasConfirmedResumeToken(t *testing.T) {
	ctx := context.Background()
	clientName := "event-exporter"
	tableName := "health_events"

	t.Run("legacy intact token returns confirmed true through all wrappers", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer db.Close()

		ts := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)

		mock.ExpectQuery("SELECT resume_token FROM resume_tokens").
			WithArgs(clientName).
			WillReturnRows(sqlmock.NewRows([]string{"resume_token"}).
				AddRow(`{"eventID":42}`))

		mock.ExpectQuery("SELECT changed_at FROM datastore_changelog WHERE id = \\$1").
			WithArgs(int64(42)).
			WillReturnRows(sqlmock.NewRows([]string{"changed_at"}).AddRow(ts))

		watcher := &PostgreSQLChangeStreamWatcher{
			db:         db,
			clientName: clientName,
			tableName:  tableName,
			events:     make(chan datastore.EventWithToken, 1),
			stopCh:     make(chan struct{}),
		}

		require.NoError(t, watcher.initializeResumePosition(ctx))

		confirmed, known := watcher.HasConfirmedResumeToken()
		assert.True(t, known)
		assert.True(t, confirmed)

		adapter := NewPostgreSQLChangeStreamAdapter(watcher)
		confirmed, known = adapter.HasConfirmedResumeToken()
		assert.True(t, known)
		assert.True(t, confirmed)

		unwrap := NewPostgreSQLChangeStreamWatcherWithUnwrap(watcher)
		confirmed, known = unwrap.HasConfirmedResumeToken()
		assert.True(t, known)
		assert.True(t, confirmed)

		wrapped := client.NewChangeStreamWatcherWithResumeControl(adapter, client.ResumeControlDecision{})
		reporter, ok := wrapped.(client.ResumePositionReporter)
		require.True(t, ok)

		confirmed, known = reporter.HasConfirmedResumeToken()
		assert.True(t, known)
		assert.True(t, confirmed)

		assert.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("legacy pruned token falls back to time.Now and returns confirmed false", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer db.Close()

		mock.ExpectQuery("SELECT resume_token FROM resume_tokens").
			WithArgs(clientName).
			WillReturnRows(sqlmock.NewRows([]string{"resume_token"}).
				AddRow(`{"eventID":42}`))

		mock.ExpectQuery("SELECT changed_at FROM datastore_changelog WHERE id = \\$1").
			WithArgs(int64(42)).
			WillReturnError(sql.ErrNoRows)

		mock.ExpectQuery("SELECT MIN\\(changed_at\\) FROM datastore_changelog WHERE id > \\$1").
			WithArgs(int64(42)).
			WillReturnRows(sqlmock.NewRows([]string{"min"}).AddRow(nil))

		watcher := &PostgreSQLChangeStreamWatcher{
			db:         db,
			clientName: clientName,
			tableName:  tableName,
			events:     make(chan datastore.EventWithToken, 1),
			stopCh:     make(chan struct{}),
		}

		require.NoError(t, watcher.initializeResumePosition(ctx))

		confirmed, known := watcher.HasConfirmedResumeToken()
		assert.True(t, known)
		assert.False(t, confirmed)
		assert.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("malformed tokens return confirmed false", func(t *testing.T) {
		for _, rawToken := range []string{`{"timestamp":"bad","eventID":42}`, `{}`} {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)

			mock.ExpectQuery("SELECT resume_token FROM resume_tokens").
				WithArgs(clientName).
				WillReturnRows(sqlmock.NewRows([]string{"resume_token"}).
					AddRow(rawToken))

			watcher := &PostgreSQLChangeStreamWatcher{
				db:         db,
				clientName: clientName,
				tableName:  tableName,
				events:     make(chan datastore.EventWithToken, 1),
				stopCh:     make(chan struct{}),
			}

			require.NoError(t, watcher.initializeResumePosition(ctx))

			confirmed, known := watcher.HasConfirmedResumeToken()
			assert.True(t, known, "token=%s", rawToken)
			assert.False(t, confirmed, "token=%s", rawToken)
			assert.NoError(t, mock.ExpectationsWereMet())
			db.Close()
		}
	})

	t.Run("initial startup eventID 0 returns confirmed false", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer db.Close()

		mock.ExpectQuery("SELECT resume_token FROM resume_tokens").
			WithArgs(clientName).
			WillReturnError(sql.ErrNoRows)

		mock.ExpectExec("INSERT INTO resume_tokens").
			WithArgs(clientName).
			WillReturnResult(sqlmock.NewResult(1, 1))

		mock.ExpectQuery("SELECT resume_token FROM resume_tokens").
			WithArgs(clientName).
			WillReturnRows(sqlmock.NewRows([]string{"resume_token"}).
				AddRow(`{"eventID":0,"timestamp":"2026-12-20T00:00:00Z"}`))

		watcher := &PostgreSQLChangeStreamWatcher{
			db:         db,
			clientName: clientName,
			tableName:  tableName,
			events:     make(chan datastore.EventWithToken, 1),
			stopCh:     make(chan struct{}),
		}

		require.NoError(t, watcher.initializeResumePosition(ctx))

		confirmed, known := watcher.HasConfirmedResumeToken()
		assert.True(t, known)
		assert.False(t, confirmed)
		assert.NoError(t, mock.ExpectationsWereMet())
	})
}
