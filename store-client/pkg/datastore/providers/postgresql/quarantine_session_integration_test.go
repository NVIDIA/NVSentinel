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

//go:build integration

package postgresql

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/nvidia/nvsentinel/commons/pkg/quarantinesession"
	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
)

// sessionEvent is one stored health event. Its check name identifies it in the result.
// An empty status means that fault-quarantine wrote no status on the event.
type sessionEvent struct {
	check   string
	status  model.Status
	after   time.Duration
	healthy bool
}

// quarantinesession.Find reads the real PostgreSQL store: the rendered SQL, the order of the
// batched read and the createdAt that it fills. Each case uses its own node in one schema.
func TestQuarantineSessionFind_Integration_ReadsTheOpenSession(t *testing.T) {
	db, _ := openEventsCleanupIntegrationDB(t, "quarantine_session")
	store := NewPostgreSQLHealthEventStore(db)
	base := time.Date(2026, 12, 7, 15, 0, 0, 0, time.UTC)

	tests := []struct {
		name      string
		node      string
		events    []sessionEvent
		wantStart time.Duration
		want      []string
	}{
		{
			name: "one session",
			node: "node-one",
			events: []sessionEvent{
				{check: "fault-1", status: model.Quarantined, after: time.Minute},
				{check: "fault-2", status: model.AlreadyQuarantined, after: 2 * time.Minute},
				{check: "skipped", after: 3 * time.Minute},
				{check: "fault-3", status: model.AlreadyQuarantined, after: 4 * time.Minute},
			},
			wantStart: time.Minute,
			want:      []string{"fault-1", "fault-2", "fault-3"},
		},
		{
			name: "two sessions",
			node: "node-two",
			events: []sessionEvent{
				{check: "old-1", status: model.Quarantined, after: 0},
				{check: "old-2", status: model.AlreadyQuarantined, after: time.Minute},
				{check: "old-end", status: model.UnQuarantined, after: 2 * time.Minute, healthy: true},
				{check: "new-1", status: model.Quarantined, after: 10 * time.Minute},
				{check: "new-2", status: model.AlreadyQuarantined, after: 11 * time.Minute},
			},
			wantStart: 10 * time.Minute,
			want:      []string{"new-1", "new-2"},
		},
		{
			name: "recovered event",
			node: "node-recovered",
			events: []sessionEvent{
				{check: "fault-1", status: model.Quarantined, after: time.Minute},
				{check: "fault-2", status: model.AlreadyQuarantined, after: 2 * time.Minute},
				{check: "fault-1-recovered", status: model.AlreadyQuarantined, after: 3 * time.Minute, healthy: true},
			},
			wantStart: time.Minute,
			want:      []string{"fault-1", "fault-2", "fault-1-recovered"},
		},
		{
			name: "first status lost after a healthy end",
			node: "node-lost",
			events: []sessionEvent{
				{check: "old-1", status: model.Quarantined, after: 0},
				{check: "old-end", status: model.UnQuarantined, after: time.Minute, healthy: true},
				{check: "lost-first", after: 10 * time.Minute},
				{check: "new-2", status: model.AlreadyQuarantined, after: 11 * time.Minute},
				{check: "new-3", status: model.AlreadyQuarantined, after: 12 * time.Minute},
			},
			wantStart: 11 * time.Minute,
			want:      []string{"new-2", "new-3"},
		},
	}

	for _, tt := range tests {
		saveSessionEvents(t, db, store, tt.node, base, tt.events)
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()

			got, err := quarantinesession.Find(ctx, store, tt.node)
			require.NoError(t, err)
			require.NotNil(t, got)
			require.Equal(t, tt.want, sessionEventChecks(t, got.Events))
			require.True(t, got.Start.Equal(base.Add(tt.wantStart)), "start %s", got.Start)
		})
	}

	t.Run("ended session", func(t *testing.T) {
		saveSessionEvents(t, db, store, "node-ended", base, []sessionEvent{
			{check: "fault-1", status: model.Quarantined, after: time.Minute},
			{check: "end", status: model.UnQuarantined, after: 2 * time.Minute, healthy: true},
		})

		got, err := quarantinesession.Find(t.Context(), store, "node-ended")
		require.NoError(t, err)
		require.Nil(t, got)
	})
}

// saveSessionEvents saves each event the way platform-connectors does, writes its status the
// way fault-quarantine does, and then sets its created_at, so that the order is exact.
func saveSessionEvents(
	t *testing.T, db *sql.DB, store *PostgreSQLHealthEventStore, node string, base time.Time, events []sessionEvent,
) {
	t.Helper()

	ctx := t.Context()

	for _, event := range events {
		require.NoError(t, store.InsertHealthEvents(ctx, &datastore.HealthEventWithStatus{
			HealthEvent: &protos.HealthEvent{NodeName: node, CheckName: event.check, IsHealthy: event.healthy},
		}))

		var id string
		require.NoError(t, db.QueryRowContext(ctx,
			`SELECT id::text FROM health_events WHERE node_name = $1 AND event_type = $2`,
			node, event.check).Scan(&id))

		if event.status != "" {
			status := datastore.Status(event.status)
			require.NoError(t, store.UpdateHealthEventStatus(ctx, id,
				datastore.HealthEventStatus{NodeQuarantined: &status}))
		}

		_, err := db.ExecContext(ctx, `UPDATE health_events SET created_at = $1 WHERE id = $2::uuid`,
			base.Add(event.after), id)
		require.NoError(t, err)
	}
}

func sessionEventChecks(t *testing.T, events []datastore.HealthEventWithStatus) []string {
	t.Helper()

	checks := make([]string, len(events))

	for i, event := range events {
		healthEvent, ok := event.HealthEvent.(map[string]any)
		require.True(t, ok, "health event %T", event.HealthEvent)

		checks[i], ok = healthEvent["checkName"].(string)
		require.True(t, ok, "check name of %v", healthEvent)
		require.False(t, event.CreatedAt.IsZero(), "createdAt of %s", checks[i])
	}

	return checks
}
