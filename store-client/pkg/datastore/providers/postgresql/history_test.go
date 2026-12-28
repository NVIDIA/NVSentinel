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
// cannot: a datastore error and an invalid query.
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
