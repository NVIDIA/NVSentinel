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

package postgresql

import (
	"context"
	"database/sql/driver"
	"errors"
	"regexp"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
	"github.com/nvidia/nvsentinel/store-client/pkg/query"
)

var historyAt = time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)

const historyBaseSQL = "node_name = $1 AND COALESCE(document->'healthevent'->>'agent', '') <> $2 AND " +
	"((document->'healthevent'->'generatedTimestamp'->>'seconds')::bigint) BETWEEN $3 AND $4 AND " +
	"(document->'healthevent'->>'processingStrategy' IS NULL OR " +
	"document->'healthevent'->>'processingStrategy' IN ($5, $6))"

var historyBaseArgs = []any{"node-1", "health-events-analyzer", int64(1797584400), int64(1797588000), "1", "3"}

func historyQuery(condition query.Condition) datastore.HealthEventHistoryQuery {
	return datastore.HealthEventHistoryQuery{
		NodeName: "node-1", From: historyAt.Add(-time.Hour), To: historyAt, Condition: condition,
	}
}

func TestHistoryWhere(t *testing.T) {
	tests := []struct {
		name      string
		condition query.Condition
		wantSQL   string
		wantArgs  []any
	}{
		{name: "base predicate only", wantSQL: historyBaseSQL, wantArgs: historyBaseArgs},
		{
			name:      "the condition's parameters follow the base predicate's",
			condition: query.Eq("healthevent.agent", "syslog-health-monitor"),
			wantSQL:   historyBaseSQL + " AND (document->'healthevent'->>'agent' = $7)",
			wantArgs:  append(append([]any{}, historyBaseArgs...), "syslog-health-monitor"),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sql, args := historyWhere(historyQuery(tt.condition))
			assert.Equal(t, tt.wantSQL, sql)
			assert.Equal(t, tt.wantArgs, args)
		})
	}
}

func TestPostgreSQLHealthEventStore_CountHealthEvents(t *testing.T) {
	countQuery := regexp.QuoteMeta("SELECT COUNT(*) FROM health_events WHERE " + historyBaseSQL)

	newStore := func(t *testing.T) (*PostgreSQLHealthEventStore, sqlmock.Sqlmock) {
		t.Helper()

		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		t.Cleanup(func() { db.Close() })

		return NewPostgreSQLHealthEventStore(db), mock
	}

	t.Run("returns the count", func(t *testing.T) {
		store, mock := newStore(t)
		mock.ExpectQuery(countQuery).WithArgs(driverValues(historyBaseArgs)...).
			WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(4))

		count, err := store.CountHealthEvents(context.Background(), historyQuery(nil))
		require.NoError(t, err)
		assert.Equal(t, int64(4), count)
		assert.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("a datastore error is returned", func(t *testing.T) {
		store, mock := newStore(t)
		mock.ExpectQuery(countQuery).WillReturnError(errors.New("canceling statement due to statement timeout"))

		_, err := store.CountHealthEvents(context.Background(), historyQuery(nil))
		require.ErrorContains(t, err, "statement timeout")
	})

	t.Run("an invalid query does not reach the datastore", func(t *testing.T) {
		store, mock := newStore(t)

		_, err := store.CountHealthEvents(context.Background(),
			datastore.HealthEventHistoryQuery{NodeName: "node-1", From: historyAt, To: historyAt.Add(-time.Second)})
		require.ErrorContains(t, err, "before it starts")
		assert.NoError(t, mock.ExpectationsWereMet())
	})
}

func driverValues(args []any) []driver.Value {
	values := make([]driver.Value, len(args))
	for i, a := range args {
		values[i] = a
	}

	return values
}

// TestAnalyzerHistoryIndexes_MatchTheHistoryQuery: each index starts with the node column and ends with the event
// time expression of the history query, and is built without blocking the health event inserts.
func TestAnalyzerHistoryIndexes_MatchTheHistoryQuery(t *testing.T) {
	const eventTime = "((document->'healthevent'->'generatedTimestamp'->>'seconds')::bigint)"

	want := []string{
		"CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_health_events_analyzer_healthy ON health_events " +
			"(node_name, (COALESCE(document->'healthevent'->>'isHealthy', 'false')), " + eventTime + ")",
		"CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_health_events_analyzer_remediated ON health_events " +
			"(node_name, (COALESCE(fault_remediated, false)), (COALESCE(document->'healthevent'->>'isFatal', 'false')), " +
			eventTime + ")",
		"CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_health_events_analyzer_time ON health_events " +
			"(node_name, " + eventTime + ")",
	}

	got := make([]string, 0, len(analyzerHistoryIndexes))
	for _, idx := range analyzerHistoryIndexes {
		got = append(got, idx.create)
		assert.Equal(t, "DROP INDEX CONCURRENTLY IF EXISTS "+idx.name, idx.drop)
	}

	assert.Equal(t, want, got)
}
