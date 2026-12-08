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

package quarantinesession

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
)

// queryMode is which rendering of the query the fake store applies.
// The helper builds one query. MongoDB and PostgreSQL render it differently,
// so each scenario runs once for each rendering.
type queryMode string

const (
	queryModeMongo    queryMode = "mongodb"
	queryModePostgres queryMode = "postgresql"
)

func TestFind_Scenarios_MatchesTheOpenSession(t *testing.T) {
	for _, mode := range []queryMode{queryModeMongo, queryModePostgres} {
		t.Run(string(mode), func(t *testing.T) {
			for _, tt := range findCases() {
				t.Run(tt.name, func(t *testing.T) {
					store := newFakeStore(mode, tt.events)
					store.latestErr = tt.latestErr
					store.eventsErr = tt.eventsErr
					store.dropEvents = tt.dropEvents

					got, err := Find(context.Background(), store, tt.node)

					if tt.wantErr != "" {
						require.ErrorContains(t, err, tt.wantErr)
						require.ErrorContains(t, err, tt.node)
						require.Nil(t, got)

						return
					}

					require.NoError(t, err)

					if tt.wantIDs == nil {
						require.Nil(t, got)

						return
					}

					require.NotNil(t, got)
					require.Equal(t, tt.wantIDs, eventIDs(got.Events))
					require.Equal(t, eventTime(tt.events, tt.wantIDs[0]), got.Start)
					require.Equal(t, got.Start, got.Events[0].CreatedAt)

					if tt.wantBatches > 0 {
						require.Equal(t, tt.wantBatches, store.batches)
					}
				})
			}
		})
	}
}

func TestFind_LatestWithoutStatus_ReturnsError(t *testing.T) {
	got, err := Find(context.Background(), &statuslessStore{}, "node-a")

	require.ErrorIs(t, err, errSessionStatusMissing)
	require.ErrorContains(t, err, "node-a")
	require.Nil(t, got)
}

func TestFind_NilStore_ReturnsError(t *testing.T) {
	got, err := Find(context.Background(), nil, "node-a")

	require.ErrorIs(t, err, errNilEventFinder)
	require.Nil(t, got)
}

func TestFind_EmptyNodeName_ReturnsError(t *testing.T) {
	got, err := Find(context.Background(), newFakeStore(queryModeMongo, nil), "")

	require.ErrorIs(t, err, errEmptyNodeName)
	require.Nil(t, got)
}

func TestFind_CancelledContext_ReturnsError(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	got, err := Find(ctx, newFakeStore(queryModeMongo, nil), "node-a")

	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, got)
}

func TestSessionQueries_RendersForMongoDB(t *testing.T) {
	start := time.Date(2026, 12, 7, 15, 0, 0, 0, time.UTC)

	require.Equal(t, map[string]any{
		fieldNodeName: "node-a",
		fieldNodeQuarantined: map[string]any{
			"$in": sessionMarkerStatuses(),
		},
	}, sessionBoundaryQuery("node-a").ToMongo())

	require.Equal(t, map[string]any{
		fieldNodeName:  "node-a",
		fieldCreatedAt: map[string]any{"$gte": start},
	}, sessionEventsQuery("node-a", start).ToMongo())
}

func TestSessionQueries_RendersForPostgreSQL(t *testing.T) {
	start := time.Date(2026, 12, 7, 15, 0, 0, 0, time.UTC)

	boundarySQL, boundaryArgs := sessionBoundaryQuery("node-a").ToSQL()
	require.Contains(t, boundarySQL,
		"COALESCE(document->'healthevent'->>'nodename', document->'healthevent'->>'nodeName') = $1")
	require.Contains(t, boundarySQL,
		"COALESCE(document->'healtheventstatus'->>'nodequarantined', "+
			"document->'healtheventstatus'->>'nodeQuarantined') IN ($2, $3, $4)")
	require.Equal(t, []any{"node-a", string(model.Quarantined), string(model.UnQuarantined), string(model.Cancelled)},
		boundaryArgs)

	eventsSQL, eventsArgs := sessionEventsQuery("node-a", start).ToSQL()
	require.Contains(t, eventsSQL, "created_at >= $2")
	require.Contains(t, eventsSQL,
		"COALESCE(document->'healthevent'->>'nodename', document->'healthevent'->>'nodeName') = $1")
	require.Equal(t, []any{"node-a", start}, eventsArgs)
}

type findCase struct {
	name        string
	node        string
	events      []storedEvent
	wantBatches int
	latestErr   error
	eventsErr   error
	dropEvents  bool
	wantIDs     []string
	wantErr     string
}

func findCases() []findCase {
	return []findCase{
		{
			name: "one session returns its events oldest first",
			node: "node-a",
			events: []storedEvent{
				ev("event-2", "node-a", model.AlreadyQuarantined, 2*time.Minute, false),
				ev("event-1", "node-a", model.Quarantined, time.Minute, false),
				ev("event-3", "node-a", model.AlreadyQuarantined, 3*time.Minute, false),
				ev("other-node", "node-b", model.Quarantined, 2*time.Minute, false),
			},
			wantIDs: []string{"event-1", "event-2", "event-3"},
		},
		{
			name: "two sessions returns only the open session",
			node: "node-a",
			events: []storedEvent{
				ev("old-1", "node-a", model.Quarantined, 0, false),
				ev("old-2", "node-a", model.AlreadyQuarantined, time.Minute, false),
				ev("old-end", "node-a", model.UnQuarantined, 2*time.Minute, true),
				ev("new-2", "node-a", model.AlreadyQuarantined, 11*time.Minute, false),
				ev("new-1", "node-a", model.Quarantined, 10*time.Minute, false),
			},
			wantIDs: []string{"new-1", "new-2"},
		},
		{
			// An earlier quarantine can stay Quarantined when its cancel was lost.
			// The current session still starts at the newest Quarantined event.
			name: "an earlier session that was never ended is left out",
			node: "node-a",
			events: []storedEvent{
				ev("old-1", "node-a", model.Quarantined, 0, false),
				ev("old-2", "node-a", model.AlreadyQuarantined, time.Minute, false),
				ev("new-1", "node-a", model.Quarantined, 10*time.Minute, false),
				ev("new-2", "node-a", model.AlreadyQuarantined, 11*time.Minute, false),
			},
			wantIDs: []string{"new-1", "new-2"},
		},
		{
			// The event that recovers is the original unhealthy report. fault-quarantine
			// removes that report from the quarantineHealthEvent annotation and leaves the
			// document in the datastore. The healthy report is a new event. It was never
			// in the annotation. Both stay in the session.
			name: "a recovered event stays in the session",
			node: "node-a",
			events: []storedEvent{
				ev("fault-1", "node-a", model.Quarantined, time.Minute, false),
				ev("fault-2", "node-a", model.AlreadyQuarantined, 2*time.Minute, false),
				ev("fault-1-recovered", "node-a", model.AlreadyQuarantined, 3*time.Minute, true),
			},
			wantIDs: []string{"fault-1", "fault-2", "fault-1-recovered"},
		},
		{
			name: "an ended session returns no events",
			node: "node-a",
			events: []storedEvent{
				ev("event-1", "node-a", model.Quarantined, time.Minute, false),
				ev("event-2", "node-a", model.AlreadyQuarantined, 2*time.Minute, false),
				ev("ended", "node-a", model.UnQuarantined, 3*time.Minute, true),
			},
		},
		{
			name: "a cancelled session returns no events",
			node: "node-a",
			events: []storedEvent{
				ev("event-1", "node-a", model.Cancelled, time.Minute, false),
				ev("event-2", "node-a", model.Cancelled, 2*time.Minute, false),
			},
		},
		{
			// Cancel marks AlreadyQuarantined events first and the Quarantined event last.
			// A cancel that stopped partway has written Cancelled on the later events, and
			// the first event is still Quarantined. The newest marker is Cancelled.
			name: "a cancel that stopped partway returns no events",
			node: "node-a",
			events: []storedEvent{
				ev("event-1", "node-a", model.Quarantined, time.Minute, false),
				ev("event-2", "node-a", model.Cancelled, 2*time.Minute, false),
				ev("event-3", "node-a", model.Cancelled, 3*time.Minute, false),
			},
		},
		{
			name: "a node with no events returns no session",
			node: "node-a",
		},
		{
			// An earlier session whose cancel was lost stays Quarantined. A later session
			// that was fully cancelled must not make that old session look open.
			name: "a later cancelled session does not reopen an earlier one",
			node: "node-a",
			events: []storedEvent{
				ev("old-1", "node-a", model.Quarantined, 0, false),
				ev("old-2", "node-a", model.AlreadyQuarantined, time.Minute, false),
				ev("new-1", "node-a", model.Cancelled, 10*time.Minute, false),
				ev("new-2", "node-a", model.Cancelled, 11*time.Minute, false),
			},
		},
		{
			name: "an event stored at the start time is included",
			node: "node-a",
			events: []storedEvent{
				ev("before", "node-a", model.AlreadyQuarantined, time.Minute, false),
				ev("event-1", "node-a", model.Quarantined, 2*time.Minute, false),
				ev("aaa-same-time", "node-a", model.AlreadyQuarantined, 2*time.Minute, false),
			},
			wantIDs: []string{"aaa-same-time", "event-1"},
		},
		{
			name:        "events keep their order across batches",
			node:        "node-a",
			events:      eventsAcrossBatches(),
			wantBatches: 2,
			wantIDs:     batchEventIDs(),
		},
		{
			name:      "a failure of the first query is returned",
			node:      "node-a",
			latestErr: errors.New("store down"),
			wantErr:   "store down",
		},
		{
			name: "a failure of the second query is returned",
			node: "node-a",
			events: []storedEvent{
				ev("event-1", "node-a", model.Quarantined, time.Minute, false),
			},
			eventsErr: errors.New("store down"),
			wantErr:   "store down",
		},
		{
			name: "a session start without createdAt is an error",
			node: "node-a",
			events: []storedEvent{
				{id: "event-1", node: "node-a", status: model.Quarantined},
			},
			wantErr: errSessionStartTime.Error(),
		},
		{
			name: "an empty event list after an open session is an error",
			node: "node-a",
			events: []storedEvent{
				ev("event-1", "node-a", model.Quarantined, time.Minute, false),
			},
			dropEvents: true,
			wantErr:    errSessionEventsMissing.Error(),
		},
	}
}

type storedEvent struct {
	id        string
	node      string
	status    model.Status
	createdAt time.Time
	healthy   bool
}

func eventsAcrossBatches() []storedEvent {
	events := make([]storedEvent, sessionBatchSize+1)
	for i := range events {
		id := fmt.Sprintf("event-%03d", i)
		status := model.AlreadyQuarantined
		if i == 0 {
			status = model.Quarantined
		}

		// Store newest first, so the test fails if Find does not sort.
		events[len(events)-1-i] = ev(id, "node-a", status, time.Duration(i)*time.Minute, false)
	}

	return events
}

func batchEventIDs() []string {
	ids := make([]string, sessionBatchSize+1)
	for i := range ids {
		ids[i] = fmt.Sprintf("event-%03d", i)
	}

	return ids
}

func ev(id, node string, status model.Status, after time.Duration, healthy bool) storedEvent {
	return storedEvent{
		id: id, node: node, status: status, healthy: healthy,
		createdAt: sessionTestStart.Add(after),
	}
}

var sessionTestStart = time.Date(2026, 12, 7, 15, 0, 0, 0, time.UTC)

func eventIDs(events []datastore.HealthEventWithStatus) []string {
	ids := make([]string, len(events))
	for i, event := range events {
		ids[i] = event.RawEvent["_id"].(string)
	}

	return ids
}

func eventTime(events []storedEvent, id string) time.Time {
	for _, event := range events {
		if event.id == id {
			return event.createdAt
		}
	}

	return time.Time{}
}

// fakeStore holds the events of a few nodes and applies the query the way one datastore renders it.
type fakeStore struct {
	mode       queryMode
	events     []storedEvent
	latestErr  error
	eventsErr  error
	dropEvents bool
	batches    int
}

func newFakeStore(mode queryMode, events []storedEvent) *fakeStore {
	return &fakeStore{mode: mode, events: events}
}

// statuslessStore returns a start event whose quarantine status did not decode.
type statuslessStore struct {
	fakeStore
}

func (s *statuslessStore) FindLatestHealthEventByQuery(
	context.Context, datastore.QueryBuilder,
) (*datastore.HealthEventWithStatus, error) {
	return &datastore.HealthEventWithStatus{CreatedAt: sessionTestStart}, nil
}

func (s *fakeStore) FindLatestHealthEventByQuery(
	_ context.Context, builder datastore.QueryBuilder,
) (*datastore.HealthEventWithStatus, error) {
	if s.latestErr != nil {
		return nil, s.latestErr
	}

	matched, err := s.matching(builder)
	if err != nil || len(matched) == 0 {
		return nil, err
	}

	latest := slices.MaxFunc(matched, func(a, b storedEvent) int {
		return compareEvents(a, b)
	})
	event := eventWithStatus(latest)

	return &event, nil
}

func (s *fakeStore) FindHealthEventsByQueryBatched(
	ctx context.Context, builder datastore.QueryBuilder, batchSize int,
	fn func([]datastore.HealthEventWithStatus) error,
) error {
	if s.eventsErr != nil {
		return s.eventsErr
	}

	if err := ctx.Err(); err != nil {
		return err
	}

	if batchSize <= 0 {
		return errors.New("batch size must be greater than zero")
	}

	if s.dropEvents {
		return nil
	}

	matched, err := s.matching(builder)
	if err != nil {
		return err
	}

	slices.SortFunc(matched, compareEvents)

	for start := 0; start < len(matched); start += batchSize {
		end := min(start+batchSize, len(matched))
		s.batches++

		batch := make([]datastore.HealthEventWithStatus, 0, end-start)
		for _, event := range matched[start:end] {
			batch = append(batch, eventWithStatus(event))
		}

		if err := fn(batch); err != nil {
			return err
		}
	}

	return nil
}

func compareEvents(a, b storedEvent) int {
	if createdAt := a.createdAt.Compare(b.createdAt); createdAt != 0 {
		return createdAt
	}

	return strings.Compare(a.id, b.id)
}

func eventWithStatus(event storedEvent) datastore.HealthEventWithStatus {
	status := datastore.Status(event.status)

	return datastore.HealthEventWithStatus{
		CreatedAt: event.createdAt,
		HealthEventStatus: datastore.HealthEventStatus{
			NodeQuarantined: &status,
		},
		HealthEvent: map[string]any{
			"nodename":  event.node,
			"ishealthy": event.healthy,
		},
		RawEvent: datastore.Event{"_id": event.id},
	}
}

func (s *fakeStore) matching(builder datastore.QueryBuilder) ([]storedEvent, error) {
	if s.mode == queryModePostgres {
		return s.matchingPostgres(builder)
	}

	return matchingMongo(s.events, builder.ToMongo())
}

func matchingMongo(events []storedEvent, filter map[string]any) ([]storedEvent, error) {
	var matched []storedEvent

	for _, event := range events {
		ok, err := eventMatchesMongo(event, filter)
		if err != nil {
			return nil, err
		}

		if ok {
			matched = append(matched, event)
		}
	}

	return matched, nil
}

func eventMatchesMongo(event storedEvent, filter map[string]any) (bool, error) {
	for field, condition := range filter {
		matches, err := valueMatchesMongo(storedField(event, field), condition)
		if err != nil || !matches {
			return false, err
		}
	}

	return true, nil
}

func storedField(event storedEvent, field string) any {
	switch field {
	case fieldNodeName:
		return event.node
	case fieldNodeQuarantined:
		return string(event.status)
	case fieldCreatedAt:
		return event.createdAt
	default:
		return nil
	}
}

func valueMatchesMongo(value, condition any) (bool, error) {
	operators, ok := condition.(map[string]any)
	if !ok {
		return value == condition, nil
	}

	for operator, operand := range operators {
		var matches bool

		switch operator {
		case "$in":
			values, ok := operand.([]any)
			if !ok {
				return false, fmt.Errorf("unexpected $in %T", operand)
			}

			matches = slices.Contains(values, value)
		case "$gte":
			bound, ok := operand.(time.Time)
			if !ok {
				return false, fmt.Errorf("unexpected $gte %T", operand)
			}

			createdAt, ok := value.(time.Time)
			if !ok {
				return false, fmt.Errorf("unexpected createdAt %T", value)
			}

			matches = !createdAt.Before(bound)
		default:
			return false, fmt.Errorf("unexpected operator %s", operator)
		}

		if !matches {
			return false, nil
		}
	}

	return true, nil
}

func (s *fakeStore) matchingPostgres(builder datastore.QueryBuilder) ([]storedEvent, error) {
	sql, args := builder.ToSQL()
	if len(args) == 0 {
		return nil, fmt.Errorf("unexpected session query SQL: %s", sql)
	}

	node, ok := args[0].(string)
	if !ok || !strings.Contains(sql, "nodename") {
		return nil, fmt.Errorf("unexpected session query SQL: %s", sql)
	}

	switch {
	case strings.Contains(sql, "nodequarantined") && strings.Contains(sql, " IN "):
		statuses := make([]string, 0, len(args)-1)
		for _, arg := range args[1:] {
			status, ok := arg.(string)
			if !ok {
				return nil, fmt.Errorf("unexpected status argument %T", arg)
			}

			statuses = append(statuses, status)
		}

		return filterEvents(s.events, func(event storedEvent) bool {
			return event.node == node && slices.Contains(statuses, string(event.status))
		}), nil
	case strings.Contains(sql, "created_at >="):
		if len(args) != 2 {
			return nil, fmt.Errorf("unexpected session query SQL: %s", sql)
		}

		start, ok := args[1].(time.Time)
		if !ok {
			return nil, fmt.Errorf("unexpected createdAt argument %T", args[1])
		}

		return filterEvents(s.events, func(event storedEvent) bool {
			return event.node == node && !event.createdAt.Before(start)
		}), nil
	default:
		return nil, fmt.Errorf("unexpected session query SQL: %s", sql)
	}
}

func filterEvents(events []storedEvent, keep func(storedEvent) bool) []storedEvent {
	var matched []storedEvent

	for _, event := range events {
		if keep(event) {
			matched = append(matched, event)
		}
	}

	return matched
}
