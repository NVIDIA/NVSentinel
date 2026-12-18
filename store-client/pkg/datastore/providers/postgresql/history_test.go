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
	"errors"
	"regexp"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
)

// The integration tests check the counts and the query plans on a real PostgreSQL. These tests cover what they
// cannot: a datastore error, an invalid query, and the index statements.
func TestPostgreSQLHealthEventStore_CountHealthEvents(t *testing.T) {
	at := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)

	newStore := func(t *testing.T) (*PostgreSQLHealthEventStore, sqlmock.Sqlmock) {
		t.Helper()

		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		t.Cleanup(func() { db.Close() })

		return NewPostgreSQLHealthEventStore(db), mock
	}

	t.Run("a datastore error is returned", func(t *testing.T) {
		store, mock := newStore(t)
		mock.ExpectQuery(regexp.QuoteMeta("SELECT COUNT(*) FROM health_events WHERE ")).
			WillReturnError(errors.New("canceling statement due to statement timeout"))

		_, err := store.CountHealthEvents(context.Background(),
			datastore.HealthEventHistoryQuery{NodeName: "node-1", From: at.Add(-time.Hour), To: at})
		require.ErrorContains(t, err, "statement timeout")
		assert.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("an invalid query does not reach the datastore", func(t *testing.T) {
		store, mock := newStore(t)

		_, err := store.CountHealthEvents(context.Background(),
			datastore.HealthEventHistoryQuery{NodeName: "node-1", From: at, To: at.Add(-time.Second)})
		require.ErrorContains(t, err, "before it starts")
		assert.NoError(t, mock.ExpectationsWereMet())
	})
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
