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
	"database/sql"
	"fmt"
	"math"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore/historytest"
	"github.com/nvidia/nvsentinel/store-client/pkg/query"
)

// CountHealthEvents on the real PostgreSQL store: the base predicate, the window ends, and the conditions in the
// form that the analyzer compiles, on events stored as platform-connectors and fault-remediation store them.
func TestCountHealthEvents_Integration_CountsTheHistory(t *testing.T) {
	db, _ := openEventsCleanupIntegrationDB(t, "history_count")
	store := NewPostgreSQLHealthEventStore(db)

	historytest.Run(t, store, func(t *testing.T, events []historytest.Event) []string {
		return saveHistoryEvents(t, db, store, events)
	})
}

// Each history query shape uses the analyzer index made for it. The planner prefers a sequential scan on a small
// table, so the test turns sequential scans off: then a plan that reads the analyzer index shows that the index
// expressions match the query's.
func TestCountHealthEvents_Integration_UsesTheAnalyzerIndexes(t *testing.T) {
	db, _ := openEventsCleanupIntegrationDB(t, "history_plan")

	// The component setup does not build them: a build on a large table would hold up the setup lock.
	var built int
	require.NoError(t, db.QueryRowContext(t.Context(), `SELECT COUNT(*) FROM pg_indexes
		WHERE schemaname = current_schema() AND indexname LIKE 'idx_health_events_analyzer_%'`).Scan(&built))
	require.Zero(t, built)

	createAnalyzerHistoryIndexes(t, db)
	store := NewPostgreSQLHealthEventStore(db)

	tests := []struct {
		name      string
		condition query.Condition
		wantIndex string
	}{
		{name: "isHealthy", condition: historytest.IsHealthy(false), wantIndex: "idx_health_events_analyzer_healthy"},
		{
			name:      "faultRemediated and isFatal",
			condition: query.And(historytest.Remediated(true), historytest.IsFatal(true)),
			wantIndex: "idx_health_events_analyzer_remediated",
		},
		{name: "no equality field", wantIndex: "idx_health_events_analyzer_time"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()

			conn, err := db.Conn(ctx)
			require.NoError(t, err)
			t.Cleanup(func() { conn.Close() })

			_, err = conn.ExecContext(ctx, "SET enable_seqscan = off")
			require.NoError(t, err)

			where, args := historyWhere(datastore.HealthEventHistoryQuery{
				NodeName: "node-1", From: historytest.Trigger.Add(-time.Hour), To: historytest.Trigger,
				Condition: tt.condition,
			})

			plan := explain(t, conn, "SELECT COUNT(*) FROM health_events WHERE "+where, args)
			require.Contains(t, plan, tt.wantIndex, "plan:\n%s", plan)

			// The count runs on the same plan.
			_, err = store.CountHealthEvents(ctx, datastore.HealthEventHistoryQuery{
				NodeName: "node-1", From: historytest.Trigger.Add(-time.Hour), To: historytest.Trigger,
				Condition: tt.condition,
			})
			require.NoError(t, err)
		})
	}
}

// The analyzer indexes run on every insert, so they must take every document that the table takes without them:
// seconds near the int64 limit, which the platform-connectors writer stores as 9223372036854776000, above the
// bigint range, and seconds of any JSON type from a writer that stores the document as it is. Only a number is
// an event time.
func TestCountHealthEvents_Integration_IndexesTakeAnyDocument(t *testing.T) {
	db, _ := openEventsCleanupIntegrationDB(t, "history_timestamp")
	ctx := t.Context()
	createAnalyzerHistoryIndexes(t, db)

	// The platform-connectors write path.
	result, err := NewPostgreSQLDatabaseClient(db, "HealthEvents").InsertManyIdempotent(ctx, []any{
		model.HealthEventWithStatus{
			CreatedAt: time.Now().UTC(),
			HealthEvent: &protos.HealthEvent{
				NodeName:           "node-1",
				Agent:              "syslog-health-monitor",
				CheckName:          "SysLogsXIDError",
				GeneratedTimestamp: &timestamppb.Timestamp{Seconds: math.MaxInt64},
				ProcessingStrategy: protos.ProcessingStrategy_EXECUTE_REMEDIATION,
			},
			HealthEventStatus: &protos.HealthEventStatus{UserPodsEvictionStatus: &protos.OperationStatus{}},
		},
	})
	require.NoError(t, err)
	require.Len(t, result.InsertedIDs, 1)

	// A writer that stores the document as it is.
	at := historytest.Trigger.Unix()
	for _, seconds := range []string{
		fmt.Sprint(at), fmt.Sprintf(`"%d"`, at), `"not a number"`, `true`, `null`, `[1]`, `{"value": 1}`,
	} {
		_, err := db.ExecContext(ctx, `INSERT INTO health_events (node_name, document) VALUES ($1, $2::jsonb)`,
			"node-1", fmt.Sprintf(`{"healthevent": {"generatedTimestamp": {"seconds": %s}}}`, seconds))
		require.NoError(t, err, "seconds %s", seconds)
	}

	count, err := NewPostgreSQLHealthEventStore(db).CountHealthEvents(ctx, datastore.HealthEventHistoryQuery{
		NodeName: "node-1", From: historytest.Trigger.Add(-time.Hour), To: historytest.Trigger,
	})
	require.NoError(t, err)
	require.Equal(t, int64(1), count, "only the event whose seconds is a number in the window")
}

// analyzerIndexStatement is the definition of one analyzer index in the schema file.
var analyzerIndexStatement = regexp.MustCompile(
	`(?s)CREATE INDEX IF NOT EXISTS idx_health_events_analyzer_\w+ ON health_events \(.*?\n\);`)

// createAnalyzerHistoryIndexes builds the analyzer indexes from docs/postgresql-schema.sql, which is where a
// database gets them, so the tests check the definitions that ship.
func createAnalyzerHistoryIndexes(t *testing.T, db *sql.DB) {
	t.Helper()

	schema, err := os.ReadFile("../../../../../docs/postgresql-schema.sql")
	require.NoError(t, err)

	statements := analyzerIndexStatement.FindAllString(string(schema), -1)
	require.Len(t, statements, 3)

	for _, statement := range statements {
		_, err := db.ExecContext(t.Context(), statement)
		require.NoError(t, err, statement)
	}
}

func explain(t *testing.T, conn *sql.Conn, statement string, args []any) string {
	t.Helper()

	rows, err := conn.QueryContext(t.Context(), "EXPLAIN "+statement, args...)
	require.NoError(t, err)

	defer rows.Close()

	var plan []string

	for rows.Next() {
		var line string
		require.NoError(t, rows.Scan(&line))

		plan = append(plan, line)
	}

	require.NoError(t, rows.Err())

	return strings.Join(plan, "\n")
}

// saveHistoryEvents stores each event as platform-connectors does, and writes faultRemediated as
// fault-remediation does. It returns the record IDs.
func saveHistoryEvents(
	t *testing.T, db *sql.DB, store *PostgreSQLHealthEventStore, events []historytest.Event,
) []string {
	t.Helper()

	ctx := t.Context()

	ids := make([]string, len(events))

	for i, event := range events {
		require.NoError(t, store.InsertHealthEvents(ctx, &datastore.HealthEventWithStatus{
			HealthEvent: event.HealthEvent(),
		}))

		require.NoError(t, db.QueryRowContext(ctx,
			`SELECT id::text FROM health_events WHERE node_name = $1 AND event_type = $2`,
			event.Node, event.Check).Scan(&ids[i]), fmt.Sprintf("event %s on %s", event.Check, event.Node))

		if !event.Remediated {
			continue
		}

		remediated := true
		require.NoError(t, store.UpdateHealthEventStatus(ctx, ids[i],
			datastore.HealthEventStatus{FaultRemediated: &remediated}))
	}

	return ids
}
